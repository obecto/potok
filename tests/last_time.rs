//! How far an input came before it ended, and what the windows make of it.

mod support;

use std::task::Poll;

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
    let day = seconds([5, 90]).window(1 << 40).accumulate((), |_, _| ());
    assert_eq!(minutes(day), [((1 << 40) / 60 * 60 + 60, 1, false)]);

    let short = seconds([5]).merge(seconds([5]).window(1 << 40).records(9).map(|w| w.end));
    let far = (1 << 40) / 60 * 60 + 60;
    assert_eq!(minutes(short), [(60, 1, false), (far, 1, false)]);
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
    assert_eq!(minutes(input().map(|x| [x]).flatten()), TO_130);
    assert_eq!(minutes(input().accumulate(0, |_, _| ())), TO_130);
    assert_eq!(minutes(input().chunks(2)), TO_130);
    assert_eq!(minutes(input().sliding(1)), TO_130);
    assert_eq!(minutes(input().skip(0)), TO_130);
    assert_eq!(minutes(input().skip_while(|_| false)), TO_130);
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
    let of_group = seconds([5, 52]).group_by(|_| (), 1).window(10);
    assert_eq!(minutes(of_group.accumulate((), |_, _| ())), expected);
    let session = seconds([5, 52]).session(10).accumulate((), |_, _| ());
    assert_eq!(minutes(session), expected);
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
