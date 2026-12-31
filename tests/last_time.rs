//! How far an input came before it ended, and what the windows make of it.

mod support;

use std::future::ready;
use std::task::Poll;
use std::time::Duration;

use futures::FutureExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Source, Window};
use support::TestRuntime;

use Event::{CompleteTo, Record};

/// Records that are their own keys. Those above 100 are left out, but the input came to them.
fn seconds(
    all: impl IntoIterator<Item = u64, IntoIter: Send + 'static>,
) -> Pipeline<impl Source<Key = u64, Record = u64> + Send + 'static> {
    let all = stream::iter(all).keyed(|second| *second);
    all.filter(|second| *second <= 100)
}

fn nothing() -> Pipeline<impl Source<Key = u64, Record = u64> + Send + 'static> {
    seconds([])
}

/// The minutes with the number of their records: `(end, count, is_complete)`.
fn minutes<T>(input: Pipeline<impl Source<Key = u64, Record = T>>) -> Vec<(u64, u32, bool)> {
    minutes_with(&TestRuntime::new(0), input)
}

fn minutes_with<T>(
    runtime: &TestRuntime,
    input: Pipeline<impl Source<Key = u64, Record = T>>,
) -> Vec<(u64, u32, bool)> {
    let windows = input.window(60).with_empty();
    let windows = windows.accumulate(0, |count, _| *count += 1);
    let windows = windows.map(|w| (w.end, w.value, w.is_complete));
    runtime.run(windows.try_collect()).unwrap()
}

/// 10 is in the first minute. 130 was left out, but the time went on to it.
const TO_130: [(u64, u32, bool); 2] = [(60, 1, true), (120, 0, true)];
/// The input did not come to the end of the first minute.
const CUT_SHORT: [(u64, u32, bool); 1] = [(60, 1, false)];

#[test]
fn a_record_that_was_left_out_still_shows_the_time() {
    assert_eq!(minutes(seconds([10, 130])), TO_130);
    assert_eq!(minutes(seconds([10])), CUT_SHORT);
    // It has to come to the end of the window.
    let every = |last| seconds([10, last]).window(110).records(9);
    for (last, is_complete) in [(109, false), (110, true)] {
        let windows: Vec<_> = TestRuntime::new(0).run(every(last).try_collect()).unwrap();
        let expected = Window {
            start: 0,
            end: 110,
            value: vec![10],
            is_complete,
        };
        assert_eq!(windows, [expected]);
    }
    let signal = |time| potok::from_events(stream::iter([Record(10, ()), CompleteTo(time)]));
    assert_eq!(minutes(signal(59)), CUT_SHORT);
    assert_eq!(minutes(signal(60)), [(60, 1, true)]);
}

/// The end of the input brings the windows, but no signal that was not there.
#[test]
fn the_time_of_the_input_is_not_a_signal() {
    let windows = seconds([10, 130]).window(60).records(9).map(|w| w.end);
    let events: Vec<_> = TestRuntime::new(0)
        .run(windows.into_events().try_collect())
        .unwrap();
    assert_eq!(events, [Record(60, 60)]);
}

/// The last windows of ten seconds end at 55, 58 and 61. The time did not go on to the last three.
#[test]
fn a_window_over_windows_that_were_cut_short_is_not_complete() {
    let tens = seconds([5, 52])
        .window(10)
        .every(3)
        .accumulate((), |_, _| ());
    let ends = tens.window(60).with_empty().accumulate(vec![], |ends, w| {
        ends.push((w.end, w.is_complete));
    });
    let ends: Vec<_> = TestRuntime::new(0).run(ends.try_collect()).unwrap();
    let [first, second] = &ends[..] else {
        panic!("two windows: {ends:?}")
    };
    let ends = vec![(10, true), (13, true), (55, false), (58, false)];
    assert_eq!((&first.value, first.is_complete), (&ends, false));
    let expected = Window {
        start: 60,
        end: 120,
        value: vec![(61, false)],
        is_complete: false,
    };
    assert_eq!(*second, expected);
}

/// The key of a window that was cut short can be far away.
#[test]
fn a_window_that_was_cut_short_brings_no_empty_ones() {
    let day = seconds([5, 90]).window(1 << 20).accumulate((), |_, _| ());
    assert_eq!(minutes(day), [((1 << 20) / 60 * 60 + 60, 1, false)]);

    let short = seconds([5]).merge(seconds([5]).window(1 << 20).records(9).map(|w| w.end));
    let far = (1 << 20) / 60 * 60 + 60;
    assert_eq!(minutes(short), [(60, 1, false), (far, 1, false)]);
}

/// The windows that the input never came to do not cost any time, however many there are.
#[test]
fn a_window_that_was_cut_short_can_be_very_long() {
    let short = |length| {
        let long = seconds([5]).window(length).records(9).map(|w| w.end);
        seconds([5]).merge(long)
    };
    support::within_limit(move || {
        for length in [77_400, 774_000, 1 << 50] {
            let far = length / 60 * 60 + 60;
            let expected = [(60, 1, false), (far, 1, false)];
            assert_eq!(minutes(short(length)), expected);

            // One group, and then two of them. The other one has nothing more to say.
            let count = |input: Pipeline<BoxedEvents>, groups| {
                let groups = input.group_by(move |x| x % groups, 2).window(60).every(20);
                let windows = groups.with_empty().accumulate(0, |count, _| *count += 1);
                let windows = windows.map(|(group, w)| (group, w.end, w.value, w.is_complete));
                let windows: Vec<_> = TestRuntime::new(0).run(windows.try_collect()).unwrap();
                windows
            };
            let first = length / 20 * 20 + 20;
            let last = |group| [0, 20, 40].map(|more| (group, first + more, 1, false));
            let one = [vec![(0, 60, 1, false)], last(0).to_vec()].concat();
            assert_eq!(count(short(length).boxed(), 1), one);
            let two = [vec![(1, 60, 1, false)], last(0).to_vec()].concat();
            assert_eq!(count(short(length).boxed(), 2), two);
        }
    });
}

/// A group is over at its time, also if that is among the windows that the input never came to.
#[test]
fn an_idle_group_ends_while_windows_are_passed_over() {
    let long = seconds([5, 20]).window(1 << 50).records(9).map(|w| w.end);
    let input = seconds([4, 7]).merge(long);
    // There is room for the group of the last record only if one of the others is over by then.
    let groups = input.group_by(|x| *x, 2).idle(500).window(60).with_empty();
    let windows = groups.records(9).map(|(_, w)| (w.end, w.is_complete));
    support::within_limit(move || {
        let windows: Vec<_> = TestRuntime::new(0).run(windows.try_collect()).unwrap();
        let far = (1 << 50) / 60 * 60 + 60;
        assert_eq!(windows, [(60, false), (60, false), (far, false)]);
    });
}

/// Every step that keeps the keys passes the time on.
#[test]
fn every_step_passes_the_time_on() {
    let input = || seconds([10, 130]);
    assert_eq!(minutes(input().boxed()), TO_130);
    assert_eq!(minutes(input().named("rain")), TO_130);
    assert_eq!(minutes(input().map(|x| x)), TO_130);
    let checked = || input().try_map(Ok::<_, potok::Error>);
    assert_eq!(minutes(checked()), TO_130);
    assert_eq!(minutes(checked().on_error(|_| Ok(None))), TO_130);
    let calls = || input().try_map_async(|x| ready(Ok::<_, potok::Error>(x)), 2);
    assert_eq!(minutes(calls()), TO_130);
    assert_eq!(minutes(calls().on_error(|_| Ok(None))), TO_130);
    assert_eq!(minutes(input().map_async(ready, 2)), TO_130);
    assert_eq!(minutes(input().map(|x| [x]).flatten()), TO_130);
    assert_eq!(minutes(input().accumulate(0, |_, _| ())), TO_130);
    assert_eq!(minutes(input().chunks(2)), TO_130);
    assert_eq!(minutes(input().sliding(1)), TO_130);
    assert_eq!(minutes(input().skip(0)), TO_130);
    assert_eq!(minutes(input().skip_while(|_| false)), TO_130);
    assert_eq!(minutes(input().map(|_| ()).changes()), TO_130);
    let changes = input().map(|_| ()).group_by(|_| (), 1).changes();
    assert_eq!(minutes(changes), TO_130);
    assert_eq!(minutes(input().take(2)), TO_130);
    assert_eq!(minutes(input().take_while(|_| true)), TO_130);
    assert_eq!(minutes(input().take_until(nothing())), TO_130);
    assert_eq!(minutes(input().graph(|x| x.map(|x| x))), TO_130);
    assert_eq!(minutes(input().group_by(|_| (), 1).chunks(2)), TO_130);
    assert_eq!(minutes(input().merge(nothing())), TO_130);
    assert_eq!(minutes(nothing().merge(input())), TO_130);
    assert_eq!(minutes(merge([input(), input()]).skip(1)), TO_130);
    assert_eq!(minutes(merge([input()])), TO_130);
    assert_eq!(minutes(nothing().concat(input())), TO_130);
    assert_eq!(minutes(input().join_as_of(seconds([1]))), TO_130);
    assert_eq!(minutes(input().with_latest_from(seconds([1]))), TO_130);

    let sorted = stream::iter([10_u64, 130, 110])
        .pipeline()
        .sort_by_time(|x| *x, 50, 9);
    assert_eq!(minutes(sorted.filter(|x| *x <= 100)), TO_130);
    let sorted = stream::iter([10_u64, 130, 1])
        .pipeline()
        .sort_by_time(|x| *x, 50, 9);
    assert_eq!(minutes(sorted.on_late(drop).filter(|x| *x <= 100)), TO_130);
    let signal = [Record(10_u64, ()), CompleteTo(130)];
    let sorted = stream::iter(signal).pipeline().sort_events(200, 9);
    assert_eq!(minutes(sorted), TO_130);

    // Between two windows, each of these gets a key that the input never came to.
    let cut = || seconds([5, 52]).window(10).accumulate((), |_, _| ());
    let expected = [(60, 1, false), (120, 1, false)];
    assert_eq!(minutes(cut().map(|_| ()).filter(|_| true)), expected);
    assert_eq!(minutes(cut().map_async(ready, 9)), expected);
    let of_group = seconds([5, 52]).group_by(|_| (), 1).window(10);
    assert_eq!(minutes(of_group.accumulate((), |_, _| ())), expected);
    let session = seconds([5, 52]).session(10).accumulate((), |_, _| ());
    assert_eq!(minutes(session), expected);
}

/// The repeat at 31 does not go on, but the input came to it. So the windows before it are over, and
/// the one from 30 on, which never got a record, is not.
#[test]
fn a_repeat_that_changes_leaves_out_shows_the_time() {
    fn windows(all: Pipeline<impl Source<Key = u64, Record = Window<u64, Vec<i32>>>>) {
        let all: Vec<_> = TestRuntime::new(0).run(all.try_collect()).unwrap();
        let expected = [(0, vec![4]), (10, vec![]), (20, vec![])];
        let expected = expected.map(|(start, value)| Window {
            start,
            end: start + 10,
            value,
            is_complete: true,
        });
        assert_eq!(all, expected);
    }
    let input = || {
        let records = stream::iter([(5_u64, 4), (31, 4)]);
        records.keyed(|r| r.0).map(|r| r.1)
    };
    windows(input().changes().window(10).with_empty().records(4));
    windows(input().graph(|x| x.changes().window(10).with_empty().records(4)));
    let groups = input().group_by(|_| (), 1).changes().map(|(_, x)| x);
    windows(groups.window(10).with_empty().records(4));
    windows(input().graph(|x| {
        let changes = x.group_by(|_| (), 1).changes().map(|(_, x)| x);
        changes.window(10).with_empty().records(4)
    }));
}

/// A step that gives the records other keys starts anew.
#[test]
fn other_keys_do_not_pass_the_time_on() {
    assert_eq!(minutes(seconds([10, 130]).keyed(|x| *x)), CUT_SHORT);
    let events = seconds([10, 130]).into_events();
    assert_eq!(minutes(potok::try_from_events(events)), CUT_SHORT);
    let sorted = seconds([10, 130]).sort_by_time(|x| *x, 5, 9);
    assert_eq!(minutes(sorted), CUT_SHORT);
}

/// The input is in another task and can end long before the windows see its last record.
#[test]
fn the_time_goes_through_a_buffer() {
    for seed in 0..100 {
        let runtime = TestRuntime::new(seed);
        let input = seconds([10, 130]).buffer_on(1, runtime.clone());
        assert_eq!(minutes_with(&runtime, input), TO_130);
        let cut = seconds([5, 52])
            .window(10)
            .every(3)
            .accumulate((), |_, _| ());
        let cut = cut.buffer_on(9, runtime.clone()).filter(|w| w.end > 50);
        let expected = [(60, 2, false), (120, 1, false)];
        assert_eq!(minutes_with(&runtime, cut), expected);
    }
}

/// While one input goes on, the other one alone does not decide.
#[test]
fn a_merge_comes_as_far_as_its_last_input() {
    let input = seconds([10, 70]).merge(seconds([20, 130]));
    assert_eq!(minutes(input), [(60, 2, true), (120, 1, true)]);
    let input = seconds([20, 130]).merge(seconds([10, 70]));
    assert_eq!(minutes(input), [(60, 2, true), (120, 1, true)]);

    // The first input ends at 52, and its window ends at 60. Meanwhile the other one goes on.
    let cut = seconds([52]).window(10).records(9).map(|w| w.end);
    assert_eq!(
        minutes(cut.merge(seconds([10, 70]))),
        [(60, 1, true), (120, 2, false)]
    );
}

// The cases that have a rule of their own.

/// A group is over when the time went on for long enough, also if only a record that was left out shows
/// it.
#[test]
fn an_idle_group_ends_by_the_time_of_the_input() {
    let chunks = |last| {
        let groups = seconds([10, 15, last]).group_by(|x| x % 2, 2).idle(95);
        let chunks = groups.chunks(9).into_events();
        let chunks: Vec<_> = TestRuntime::new(0).run(chunks.try_collect()).unwrap();
        chunks
    };
    let (even, odd) = ((0, vec![10]), (1, vec![15]));
    // What a group still holds has the latest time so far.
    assert_eq!(
        chunks(104),
        [Record(15, even.clone()), Record(15, odd.clone())]
    );
    assert_eq!(
        chunks(105),
        [Record(105, even.clone()), Record(105, odd.clone())]
    );
    assert_eq!(chunks(110), [Record(105, even), Record(110, odd)]);

    let groups = seconds([10, 130]).group_by(|_| (), 1).idle(80);
    let windows = groups.window(20).with_empty().accumulate(0, |n, _| *n += 1);
    let windows = windows.map(|(_, w)| (w.end, w.value, w.is_complete));
    let windows: Vec<_> = TestRuntime::new(0).run(windows.try_collect()).unwrap();
    let empty = |end| (end, 0, true);
    let expected = [(20, 1, true), empty(40), empty(60), empty(80)];
    assert_eq!(windows, expected);
}

/// Windows of ten seconds, every three, to see how far a step came that ended the stream before its
/// input: the first minute is complete only if the step itself read something from 60 on.
fn tens<T: Clone>(input: Pipeline<impl Source<Key = u64, Record = T>>) -> Vec<(u64, bool)> {
    let tens = input.window(10).every(3).accumulate((), |_, _| ());
    let minutes = tens.window(60).accumulate((), |_, _| ());
    let minutes = minutes.map(|w| (w.end, w.is_complete));
    TestRuntime::new(0).run(minutes.try_collect()).unwrap()
}

/// Sends one record when it is asked for the `polls`th time.
fn after(polls: u32) -> Pipeline<impl Source<Record = ()>> {
    let mut left = polls;
    let one = stream::poll_fn(move |cx| {
        cx.waker().wake_by_ref();
        left -= 1;
        if left == 0 {
            Poll::Ready(Some(()))
        } else {
            Poll::Pending
        }
    });
    one.pipeline()
}

/// Nothing more comes after these events, and the input does not end either.
fn quiet(events: Vec<Event<u64, u64>>) -> Pipeline<impl Source<Key = u64, Record = u64>> {
    let events = stream::iter(events).chain(stream::pending());
    potok::from_events(events).filter(|x| *x <= 100)
}

/// Ends without a value when it is asked for the second time.
fn no_value() -> Pipeline<impl Source<Record = ()>> {
    let mut is_first = true;
    let nothing = stream::poll_fn(move |_| match std::mem::take(&mut is_first) {
        true => Poll::Pending,
        false => Poll::Ready(None::<()>),
    });
    nothing.pipeline()
}

/// `take`, `take_while` and `take_until` count what they read themselves.
#[test]
fn an_early_end_counts_what_the_step_has_read() {
    // `take`: the last record that it keeps.
    assert_eq!(minutes(seconds([10, 130]).take(1)), CUT_SHORT);
    assert_eq!(
        tens(seconds([52, 61, 62]).take(1)),
        [(60, false), (120, false)]
    );
    assert_eq!(
        tens(seconds([52, 61, 62]).take(2)),
        [(60, true), (120, false)]
    );
    let cut = seconds([52]).window(10).every(3).accumulate((), |_, _| ());
    assert_eq!(minutes(cut.take(3)), [(60, 2, false), (120, 1, false)]);

    // `take_while`: also the record at which it stops.
    let all = || stream::iter([10_u64, 130, 190]).keyed(|second| *second);
    assert_eq!(minutes(all().take_while(|x| *x < 100)), TO_130);

    // `take_until`: the last record or signal, but not what a step before it left out later.
    let two = || quiet(vec![Record(52, 52), Record(60, 60)]);
    assert_eq!(
        tens(two().take_until(after(2))),
        [(60, false), (120, false)]
    );
    assert_eq!(tens(two().take_until(after(3))), [(60, true), (120, false)]);
    let left_out = quiet(vec![Record(10, 10), Record(130, 130)]);
    assert_eq!(minutes(left_out.take_until(after(3))), CUT_SHORT);
}

/// `take_until` has read the record at 130, and only the `filter` after it leaves that one out.
#[test]
fn a_record_that_is_left_out_after_take_until_shows_the_time() {
    let minutes_until = |polls| {
        let events = stream::iter([Record(10_u64, 10), Record(130, 130)]);
        let input = potok::from_events(events.chain(stream::pending()));
        minutes(input.take_until(after(polls)).filter(|x| *x <= 100))
    };
    assert_eq!(minutes_until(2), CUT_SHORT);
    assert_eq!(minutes_until(3), TO_130);
}

/// Without a value of the other input, there is no pair any more, and the stream ends.
#[test]
fn an_input_without_any_pair_counts_as_far_as_it_was_read() {
    let main = || potok::from_events(stream::iter([Record(130, 1), Record(190, 1)]));
    let others = || seconds([10]).map(|_| ());
    let early = main().join_as_of(nothing()).map(|_| ());
    assert_eq!(minutes(others().merge(early)), TO_130);

    // The other input ends after one record of the main one.
    let early = main().with_latest_from(no_value()).map(|_| ());
    assert_eq!(minutes(others().merge(early)), TO_130);
}

/// What a buffer has read ahead depends on the speed, so it does not count.
#[test]
fn an_early_end_after_a_buffer_does_not_depend_on_speed() {
    for seed in 0..100 {
        let runtime = TestRuntime::new(seed);
        let input = seconds([10, 20, 130]).buffer_on(9, runtime.clone()).take(2);
        assert_eq!(minutes_with(&runtime, input), [(60, 2, false)]);
    }
}

/// All records have been read when the first call is finished, but only two results come out.
#[test]
fn an_early_end_after_async_calls_does_not_count_what_was_read_ahead() {
    let runtime = TestRuntime::new(0);
    let call = |takes| {
        let runtime = runtime.clone();
        move |second: u64| {
            runtime
                .sleep(Duration::from_millis(takes))
                .map(move |()| second)
        }
    };
    for takes in [0, 5] {
        let input = seconds([10, 20, 130]).map_async(call(takes), 9);
        assert_eq!(minutes_with(&runtime, input.take(2)), [(60, 2, false)]);
        // Here the result that ends the stream shows the time, and a signal does too.
        let all = || stream::iter([10_u64, 130, 190]).keyed(|second| *second);
        let input = all().map_async(call(takes), 9).take_while(|x| *x < 100);
        assert_eq!(minutes_with(&runtime, input), TO_130);
        let signal = potok::from_events(stream::iter([Record(10, 10), CompleteTo(130)]));
        let input = signal.map_async(call(takes), 9);
        assert_eq!(minutes_with(&runtime, input), TO_130);
    }
}

#[test]
fn the_second_stream_of_concat_decides() {
    assert_eq!(
        minutes(seconds([10]).concat(seconds([20, 130]))),
        [(60, 2, true), (120, 0, true)]
    );
    assert_eq!(
        minutes(seconds([10, 130]).concat(seconds([20]))),
        [(60, 2, false)]
    );
    // It also does if none of its records are left.
    let all_left_out = seconds([10, 130]).concat(seconds([110]));
    assert_eq!(minutes(all_left_out), [(60, 1, true)]);
    // The first one decides only if the second one had nothing at all.
    assert_eq!(minutes(seconds([10, 130]).concat(nothing())), TO_130);
    let no_streams: [Pipeline<potok::Boxed<'_, u64, u64>>; 0] = [];
    assert_eq!(
        minutes(seconds([10, 130]).concat(merge(no_streams))),
        TO_130
    );
    assert_eq!(minutes(nothing().concat(seconds([10, 130]))), TO_130);
}

/// A signal is enough for the second stream to decide.
#[test]
fn a_stream_with_only_a_signal_came_to_its_time() {
    let first = || seconds([10, 130]);
    let to_40 = || vec![CompleteTo(40)];
    let input = potok::from_events(stream::iter(to_40()));
    assert_eq!(minutes(first().concat(input)), CUT_SHORT);
    let input = stream::iter(to_40()).pipeline().sort_events(5, 9);
    assert_eq!(minutes(first().concat(input)), CUT_SHORT);
    // Two steps that end the stream early.
    let input = quiet(to_40()).take_until(after(2));
    assert_eq!(minutes(first().concat(input)), CUT_SHORT);
    let input = quiet(to_40()).with_latest_from(no_value());
    assert_eq!(minutes(first().concat(input.map(|(x, ())| x))), CUT_SHORT);
}

/// The other input of these steps can be further, but the pairs have the time of the main one.
#[test]
fn only_the_main_input_of_a_join_counts() {
    let other = || stream::iter([1_u64, 130]).keyed(|x| *x);
    assert_eq!(minutes(seconds([10]).join_as_of(other())), CUT_SHORT);
    assert_eq!(minutes(seconds([10]).with_latest_from(other())), CUT_SHORT);
}

/// Windows of ten seconds, every three, over 5 and 52. The input ends at 52, and the last keys are 55,
/// 58 and 61.
fn cut_short() -> Pipeline<impl Source<Key = u64, Record = u64> + Send + 'static> {
    let windows = seconds([5, 52]).window(10).every(3).records(10);
    windows.map(|window| window.end)
}

/// Whether the task before the buffer is ahead depends on the seed. The result must not.
#[test]
fn what_a_buffer_knows_already_does_not_count_yet() {
    fn check(
        second: impl Fn() -> Pipeline<BoxedEvents>,
        stopped: &[(u64, u32, bool)],
        all: &[(u64, u32, bool)],
    ) {
        for seed in 0..100 {
            let runtime = TestRuntime::new(seed);
            let input = || {
                let first = stream::iter([10_u64, 130]).keyed(|second| *second);
                first.concat(second()).buffer_on(8, runtime.clone())
            };
            let until_130 = input().take_while(|second| *second < 100);
            assert_eq!(minutes_with(&runtime, until_130), stopped, "seed {seed}");
            assert_eq!(minutes_with(&runtime, input()), all, "seed {seed}");
        }
    }
    // The stop has read 130 and nothing of the second input.
    let all = [(60, 1, true), (120, 0, true), (180, 1, false)];
    check(|| events(vec![CompleteTo(40)]), &TO_130, &all);
    check(|| left_out(40), &TO_130, &all);
    // This one comes to the end of the last window, but only after the stop.
    let all = [(60, 1, true), (120, 0, true), (180, 1, true)];
    check(|| left_out(190), &TO_130, &all);
}

type BoxedEvents = potok::Boxed<'static, u64, u64>;

fn events(all: Vec<Event<u64, u64>>) -> Pipeline<BoxedEvents> {
    potok::from_events(stream::iter(all)).boxed()
}

/// One record that a `filter` leaves out.
fn left_out(second: u64) -> Pipeline<BoxedEvents> {
    let one = stream::iter([second]).keyed(|second| *second);
    one.filter(|_| false).boxed()
}

/// The keys at the end of the first stream are later than its input. What the second one brings
/// counts only from there on.
#[test]
fn a_stream_after_one_that_was_cut_short_does_not_change_its_windows() {
    let first_minute = (60, 4, false);
    let alone = [first_minute, (120, 1, false)];
    assert_eq!(minutes(cut_short()), alone);
    assert_eq!(minutes(cut_short().concat(nothing())), alone);
    assert_eq!(minutes(nothing().concat(cut_short())), alone);
    assert_eq!(
        minutes(cut_short().concat(events(vec![CompleteTo(40)]))),
        alone
    );
    assert_eq!(minutes(cut_short().concat(left_out(70))), alone);

    let further = [first_minute, (120, 1, true)];
    assert_eq!(minutes(cut_short().concat(left_out(130))), further);
    let signal = events(vec![CompleteTo(130)]);
    assert_eq!(minutes(cut_short().concat(signal)), further);
    let second = || events(vec![Record(200, 200)]);
    let further = [
        first_minute,
        (120, 1, true),
        (180, 0, true),
        (240, 1, false),
    ];
    assert_eq!(minutes(cut_short().concat(second())), further);
    // A buffer that has not given anything yet knows no time.
    let runtime = TestRuntime::new(0);
    let input = cut_short().concat(second().buffer_on(1, runtime.clone()));
    assert_eq!(minutes_with(&runtime, input), further);
    // A live one can hold everything by then, but it has not given anything either.
    let live = second().live_buffer_on(9, Duration::ZERO, runtime.clone());
    runtime.settle();
    assert_eq!(minutes_with(&runtime, cut_short().concat(live)), further);

    // Nothing at 61 closes the first minute, so the second stream does.
    let to_58 = || cut_short().filter(|end| *end < 60);
    assert_eq!(minutes(to_58().concat(nothing())), [first_minute]);
    let further = [(60, 4, true), (120, 0, true)];
    assert_eq!(minutes(to_58().concat(left_out(130))), further);

    // Async calls that are still running when all of this has been read.
    let runtime = TestRuntime::new(0);
    let sleeper = runtime.clone();
    let call = move |end| {
        let sleep = sleeper.sleep(Duration::from_millis(5));
        sleep.map(move |()| end)
    };
    let input = cut_short().concat(left_out(130)).map_async(call, 9);
    let expected = [first_minute, (120, 1, true)];
    assert_eq!(minutes_with(&runtime, input), expected);

    for seed in 0..100 {
        let runtime = TestRuntime::new(seed);
        let input = cut_short().concat(left_out(130));
        let input = input.buffer_on(8, runtime.clone());
        let expected = [first_minute, (120, 1, true)];
        assert_eq!(minutes_with(&runtime, input), expected, "seed {seed}");
        let input = cut_short().buffer_on(8, runtime.clone()).concat(nothing());
        assert_eq!(minutes_with(&runtime, input), alone, "seed {seed}");
    }
}

#[test]
fn an_empty_second_stream_changes_no_kind_of_window() {
    fn check<T: Clone + Send + 'static>(
        cut: impl Fn() -> Pipeline<potok::Boxed<'static, u64, T>>,
        expected: &[(u64, u32, bool)],
    ) {
        let empty = || stream::iter([]).keyed(|_: &T| 0);
        assert_eq!(minutes(cut()), expected);
        assert_eq!(minutes(cut().concat(empty())), expected);
        let grouped = cut().concat(empty()).group_by(|_| (), 1);
        let windows = grouped.window(60).with_empty();
        let windows = windows.accumulate(0, |count, _| *count += 1);
        let windows = windows.map(|((), w)| (w.end, w.value, w.is_complete));
        let windows = TestRuntime::new(0).run(windows.try_collect::<Vec<_>>());
        assert_eq!(windows.unwrap(), expected);
    }
    check(|| cut_short().boxed(), &[(60, 4, false), (120, 1, false)]);
    let groups = || seconds([5, 52]).group_by(|x| *x, 2).window(20).every(4);
    let groups = || groups().accumulate((), |_, _| ());
    check(|| groups().boxed(), &[(60, 3, false), (120, 4, false)]);
    let sessions = || seconds([5, 52]).session(10).accumulate((), |_, _| ());
    check(|| sessions().boxed(), &[(60, 1, false), (120, 1, false)]);
    // The keys are 1000 and 1500, but the input ends at 700. So nothing shows the minutes between.
    let input = || stream::iter([5_u64, 700]).keyed(|second| *second);
    let long = || input().window(1000).every(500).records(9);
    check(|| long().boxed(), &[(1020, 1, false), (1560, 1, false)]);
}

/// What a step has read before the windows were attached still counts, also when its input is gone.
#[test]
fn what_was_read_before_the_window_was_attached_counts() {
    fn check<T>(mut input: Pipeline<impl Source<Key = u64, Record = T>>, polls: u32) {
        let runtime = TestRuntime::new(0);
        runtime.run(async {
            let mut left = polls;
            stream::poll_fn(|cx| {
                left -= 1;
                let _ = input.poll_next_unpin(cx);
                if left == 0 {
                    Poll::Ready(Some(()))
                } else {
                    Poll::Pending
                }
            })
            .next()
            .await;
        });
        assert_eq!(minutes_with(&runtime, input), TO_130);
    }
    let late = || {
        let mut is_first = true;
        let ten = stream::poll_fn(move |_| match std::mem::take(&mut is_first) {
            true => Poll::Pending,
            false => Poll::Ready(None),
        });
        potok::from_events(ten.chain(stream::iter([Record(10_u64, 10_u64)])))
    };
    check(left_out(130).merge(late()), 1);
    check(late().merge(left_out(130)), 1);
    check(merge([left_out(130), late().boxed(), left_out(20)]), 1);
}

#[test]
fn a_step_that_still_holds_records_knows_how_far_its_input_came() {
    fn check<T>(input: Pipeline<impl Source<Key = u64, Record = T>>) {
        check_with(&TestRuntime::new(0), input);
    }
    fn check_with<T>(
        runtime: &TestRuntime,
        mut input: Pipeline<impl Source<Key = u64, Record = T>>,
    ) {
        runtime.run(input.try_next()).unwrap().unwrap();
        assert_eq!(minutes_with(runtime, input), TO_130);
    }
    let input = || seconds([5, 10, 130]);
    check(input().graph(|x| x.chunks(3).flatten()));
    check(input().chunks(3).flatten());
    check(input().map(|x| [x]).flatten());
    check(input().group_by(|x| *x, 2).chunks(3));
    check(input().concat(nothing()));
    check(nothing().concat(input()));
    check(input().take_until(nothing()));
    check(input().join_as_of(seconds([1])));
    check(input().with_latest_from(seconds([1])));
    let runtime = TestRuntime::new(0);
    check_with(&runtime, input().buffer_on(8, runtime.clone()));
    check(input().boxed().named("input"));
    let sorted = stream::iter([10_u64, 5, 130]).pipeline();
    check(sorted.sort_by_time(|x| *x, 200, 9).filter(|x| *x <= 100));
}

/// Without `chunks`, 130 closes the first minute before the second input is read. A step that holds
/// it until the end must not change that: what the first input has given still counts.
#[test]
fn the_time_does_not_go_back_in_the_second_stream_of_concat() {
    let expected = [(60, 1, true), (120, 0, true), (180, 1, false)];
    let first = || stream::iter([10_u64, 20, 130]).keyed(|second| *second);
    let seconds_of = [
        || nothing().boxed(),
        || events(vec![CompleteTo(40)]),
        || left_out(40),
        || events(vec![CompleteTo(140)]),
    ];
    for second in seconds_of {
        assert_eq!(minutes(first().concat(second()).chunks(2)), expected);
        for seed in 0..50 {
            let runtime = TestRuntime::new(seed);
            let input = first().concat(second()).buffer_on(8, runtime.clone());
            assert_eq!(minutes_with(&runtime, input.chunks(2)), expected);
            let input = first().concat(second()).chunks(2);
            let input = input.buffer_on(8, runtime.clone());
            assert_eq!(minutes_with(&runtime, input), expected);
        }
    }
    // A signal is given too.
    let first = events(vec![Record(10, 10), CompleteTo(130)]);
    let input = first.concat(events(vec![CompleteTo(40)]));
    assert_eq!(minutes(input.chunks(2)), TO_130);
    // What was left out of the first input was not given.
    let first = || seconds([10, 130]);
    assert_eq!(
        minutes(first().concat(events(vec![CompleteTo(40)]))),
        CUT_SHORT
    );
    assert_eq!(minutes(first().concat(left_out(40))), CUT_SHORT);
    assert_eq!(minutes(first().concat(left_out(70))), [(60, 1, true)]);
}

/// The minutes that come out before the error at the end.
fn minutes_before_an_error<T>(
    runtime: &TestRuntime,
    input: Pipeline<impl Source<Key = u64, Record = T>>,
) -> Vec<(u64, u32, bool)> {
    let windows = input.window(60).with_empty();
    let mut windows = windows.accumulate(0, |count, _| *count += 1);
    let mut all = vec![];
    runtime.run(async {
        while let Ok(window) = windows.try_next().await {
            let w = window.expect("an error comes at the end");
            all.push((w.end, w.value, w.is_complete));
        }
    });
    all
}

/// The window ends at 130, but its input at 11. The other input came to 130 before it failed.
#[test]
fn an_error_that_waits_does_not_take_back_the_time() {
    let long = || seconds([11]).window(130).records(1).map(|w| w.end);
    let check = |runtime: &TestRuntime, failing: Pipeline<BoxedEvents>| {
        let windows = minutes_before_an_error(runtime, long().merge(failing));
        assert_eq!(windows, TO_130);
    };
    let fails = |second| match second {
        140 => Err("bad"),
        _ => Ok(second),
    };
    let all = || stream::iter([10_u64, 130, 140]).keyed(|second| *second);
    let input = || all().filter(|second| *second != 130);
    let runtime = TestRuntime::new(0);
    check(&runtime, input().try_map(fails).boxed());
    check(&runtime, input().try_map(fails).map(|x| x).boxed());
    for seed in 0..20 {
        let runtime = TestRuntime::new(seed);
        let buffer = |input: Pipeline<BoxedEvents>| input.buffer_on(1, runtime.clone());
        check(&runtime, buffer(input().try_map(fails).boxed()).boxed());
        // Here the step after the buffer fails.
        check(&runtime, buffer(input().boxed()).try_map(fails).boxed());
        // The record at 140 finds no room, which also shows that the input came to it.
        let live = input().live_buffer_on(1, Duration::ZERO, runtime.clone());
        assert_eq!(runtime.settle(), 0, "it has ended before the first read");
        check(&runtime, live.boxed());
    }
}

/// The signal at 200 ends a window at 140, and the next step fails with that. The input came to 200.
#[test]
fn an_error_after_a_signal_does_not_take_back_the_time() {
    let left = || seconds([10]).concat(seconds([11]).window(130).records(1).map(|w| w.end));
    let right = || events(vec![Record(20, 20), CompleteTo(200)]);
    let check = |runtime: &TestRuntime, right: Pipeline<BoxedEvents>, way: usize| {
        let windows = right.window(140).records(1);
        let failing = match way {
            0 => windows.try_map(|_| Err("bad")).boxed(),
            1 => windows.boxed().try_map(|_| Err("bad")).boxed(),
            2 => windows
                .map(|w| vec![w])
                .flatten()
                .try_map(|_| Err("bad"))
                .boxed(),
            _ => windows.graph(|w| w).try_map(|_| Err("bad")).boxed(),
        };
        let windows = minutes_before_an_error(runtime, left().merge(failing));
        assert_eq!(windows, TO_130, "way {way}");
    };
    for way in 0..4 {
        let runtime = TestRuntime::new(0);
        check(&runtime, right(), way);
        for capacity in [1, 8] {
            let buffered = right().buffer_on(capacity, runtime.clone());
            check(&runtime, buffered.boxed(), way);
        }
    }
}

/// The key of an error says nothing about the input.
#[test]
fn an_error_with_a_late_key_does_not_move_the_time() {
    let long = || seconds([11]).window(130).records(1).map(|w| w.end);
    let failing =
        || seconds([10]).merge(long().map(|end| end + 1).try_map(|_| Err::<u64, _>("bad")));
    let windows = minutes_before_an_error(&TestRuntime::new(0), long().merge(failing()));
    assert_eq!(windows, CUT_SHORT);
}

/// While `take_until` and `with_latest_from` wait for the next item, the source leaves out others.
#[test]
fn an_early_end_does_not_depend_on_what_was_left_out_since() {
    let input = || {
        let more = stream::iter([Record(130, 130)]).chain(stream::pending());
        let input = cut_short().concat(potok::from_events(more));
        input.filter(|second| *second < 130)
    };
    let below_60 = |second: &u64| *second < 60;
    let expected = [(60, 4, false)];
    for polls in 6..9 {
        let until = input().take_until(after(polls));
        assert_eq!(minutes(until.filter(below_60)), expected);

        // Without any value, no pair is possible, so only the time is left.
        let mut left = polls;
        let nothing = stream::poll_fn(move |cx| {
            cx.waker().wake_by_ref();
            left -= 1;
            match left {
                0 => Poll::Ready(None::<()>),
                _ => Poll::Pending,
            }
        });
        let pairs = input().with_latest_from(nothing.pipeline());
        let pairs = pairs.map(|(second, ())| second);
        assert_eq!(minutes(seconds([10]).merge(pairs)), CUT_SHORT);
    }
    // An error of the other stream. At 61, the first input goes on before it.
    let windows =
        seconds([61]).merge(input().take_until(after(6).try_map(|()| Err::<(), _>("bad"))));
    let windows = minutes_before_an_error(&TestRuntime::new(0), windows);
    assert_eq!(windows, [(60, 4, true)]);
}

/// The last key of the first stream is 61, but its input was at 52. What it left out at the end comes
/// after that, and counts only if the second stream has nothing at all.
#[test]
fn what_the_first_stream_of_concat_left_out_at_its_end_does_not_count() {
    let below_60 = |second: &u64| *second < 60;
    let first = || cut_short().concat(left_out(130));
    let alone = [(60, 4, true), (120, 0, true)];
    assert_eq!(minutes(first().concat(nothing()).filter(below_60)), alone);
    for seconds in [events(vec![CompleteTo(40)]), left_out(40)] {
        let input = first().concat(seconds).filter(below_60);
        assert_eq!(minutes(input), [(60, 4, false)]);
    }
    for seed in 0..20 {
        let runtime = TestRuntime::new(seed);
        let first = first().buffer_on(1, runtime.clone());
        let input = first.concat(events(vec![CompleteTo(40)]));
        let input = input.filter(below_60);
        assert_eq!(minutes_with(&runtime, input), [(60, 4, false)]);
    }
}

/// A signal after the windows that were cut short shows that the input went on. The program has read
/// this stream to its end, so the merge has no signal, only the time.
#[test]
fn an_early_end_counts_a_signal_after_windows_that_were_cut_short() {
    let signal = stream::iter([CompleteTo(130)]).chain(stream::pending());
    let input = cut_short().concat(potok::from_events(signal));
    let mut input = input.take_until(after(8)).boxed();
    let runtime = TestRuntime::new(0);
    while runtime.run(input.try_next()).unwrap().is_some() {}
    let both = [(60, 4, true), (120, 1, true)];
    assert_eq!(minutes(input.merge(cut_short())), both);
}

/// The program can read a record before it combines the stream with another one.
#[test]
fn what_a_stream_gave_before_it_was_combined_does_not_move_the_time() {
    let read = |mut stream: Pipeline<BoxedEvents>, count| {
        for _ in 0..count {
            TestRuntime::new(0).run(stream.try_next()).unwrap().unwrap();
        }
        stream
    };
    let second = read(events(vec![Record(65, 65), Record(100, 100)]), 1);
    let input = cut_short().concat(second);
    assert_eq!(minutes(input), [(60, 4, false), (120, 2, false)]);

    // The merge stops at 5, although the other input is at 50.
    let other = events(vec![Record(30, 30)]).concat(events(vec![Record(50, 50)]));
    let input = seconds([5]).merge(read(other.boxed(), 2)).take(1);
    assert_eq!(tens_of(input), [(10, false)]);
}

/// The other input has only one window, which is read first. It ends at 60, and its input at 42.
#[test]
fn an_early_end_after_a_merge_does_not_count_the_other_input() {
    let runtime = TestRuntime::new(0);
    let window = || seconds([42]).window(60).records(9).map(|w| w.end);
    assert_eq!(tens_of(seconds([5]).merge(window()).take(1)), [(10, false)]);
    let buffered = window().buffer_on(1, runtime.clone());
    let windows = seconds([5]).merge(buffered).take(1).window(10).records(9);
    let window = runtime.run(windows.try_collect::<Vec<_>>()).unwrap();
    assert_eq!(window.len(), 1);
    assert!(!window[0].is_complete);
}

fn tens_of(input: Pipeline<impl Source<Key = u64, Record = u64>>) -> Vec<(u64, bool)> {
    let tens = input.window(10).records(9).map(|w| (w.end, w.is_complete));
    TestRuntime::new(0).run(tens.try_collect()).unwrap()
}

/// The key 60 passes over some windows of the other group. Of those that contain it, none is lost.
#[test]
fn windows_that_go_on_after_a_window_that_was_cut_short_come_out() {
    let short = seconds([50]).window(60).records(9).map(|w| w.end);
    let input = seconds([5]).merge(short);
    let input = input.concat(events(vec![CompleteTo(100)]));
    let windows = input.group_by(|x| *x, 2).window(20).every(10).with_empty();
    let windows = windows.accumulate(0, |count, _| *count += 1);
    let windows = windows.map(|(group, w)| (group, w.end, w.value, w.is_complete));
    let mut windows: Vec<_> = TestRuntime::new(0).run(windows.try_collect()).unwrap();
    windows.retain(|(group, ..)| *group == 5);
    let ends: Vec<_> = windows
        .iter()
        .map(|(_, end, count, _)| (*end, *count))
        .collect();
    let empty = [30, 40, 50, 70, 80, 90, 100].map(|end| (end, 0));
    assert_eq!(ends, [&[(20, 1)][..], &empty].concat());
    assert!(windows.iter().all(|(.., is_complete)| *is_complete));
}
