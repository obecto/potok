//! Goes from stored readings to live ones, without a gap and without repeats.
//!
//! ```sh
//! cargo run --example stored_to_live --features tokio
//! ```
//!
//! The sensor and its storage are made up. The sensor takes ten readings in a second. The program
//! starts after reading 3, and the sensor takes two more while the program reads the storage.

use std::time::Duration;

use futures::stream::{self, Stream, TryStreamExt};
use potok::prelude::*;
use potok::{BoxError, Source};

#[derive(Clone, Debug, PartialEq)]
struct Reading {
    /// In tenths of a second.
    time: u64,
    celsius: f64,
    /// Only to show where it comes from. A real reading does not need it.
    origin: &'static str,
}

/// A stream of readings and the time where it begins or ends.
type Opened<S> = Result<(S, u64), BoxError>;

/// Every reading once and in order: first the stored ones, then the live ones.
///
/// `open_live` gives every reading after the time next to it. `read_storage` gives every reading up
/// to and including the time next to it, and none after that: a later one would come twice.
async fn stored_to_live(
    open_live: impl Future<Output = Opened<impl Stream<Item = Reading> + Send + 'static>>,
    read_storage: impl Future<Output = Opened<impl Stream<Item = Reading>>>,
) -> Result<Pipeline<impl Source<Key = u64, Record = Reading>>, BoxError> {
    // The live input comes first, so that nothing is lost while the storage is read.
    let (live, live_from) = open_live.await?;
    let live = live
        .keyed(|r| r.time)
        .live_buffer(10_000, Duration::from_secs(5));

    let (stored, complete_to) = read_storage.await?;
    if complete_to < live_from {
        return Err("records are missing between the stored and the live part".into());
    }

    let stored = stored.keyed(|r| r.time);
    Ok(stored.concat(live.skip_while(move |r| r.time <= complete_to)))
}

const STEP: Duration = Duration::from_millis(100);

/// What the made-up sensor measures at this time.
fn reading(time: u64, origin: &'static str) -> Reading {
    let celsius = 20.0 + time as f64 / 2.0;
    Reading {
        time,
        celsius,
        origin,
    }
}

/// The readings after time 3, one after each step.
async fn open_live() -> Opened<impl Stream<Item = Reading> + Send + 'static> {
    let live_from = 3;
    println!("The live input has every reading after time {live_from}.");
    let next = |time| async move {
        tokio::time::sleep(STEP).await;
        Some((reading(time, "live"), time + 1))
    };
    Ok((stream::unfold(live_from + 1, next), live_from))
}

/// The readings up to time 5. It takes a little more than two steps to find them.
async fn read_storage() -> Opened<impl Stream<Item = Reading>> {
    tokio::time::sleep(STEP * 5 / 2).await;
    let complete_to = 5;
    println!("The storage has every reading up to time {complete_to}.");
    let readings = (0..=complete_to).map(|time| reading(time, "stored"));
    Ok((stream::iter(readings), complete_to))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let mut readings = stored_to_live(open_live(), read_storage()).await?;
    for expected in 0..10 {
        let reading = readings.try_next().await?;
        let reading = reading.expect("the live input has no end");
        assert_eq!(reading.time, expected, "one is missing or came twice");
        let (celsius, origin) = (reading.celsius, reading.origin);
        println!("time {expected}: {celsius:.1} °C, {origin}");
    }
    println!("Every reading from time 0 to 9 came once.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use potok::{Error, ErrorKind};
    use proptest::prelude::*;

    use super::*;

    /// Readings that can have the same time. The value is the position, so they all differ.
    fn readings() -> impl Strategy<Value = Vec<Reading>> {
        let steps = prop::collection::vec(0..3_u64, 0..30);
        steps.prop_map(|steps| {
            let times = steps.into_iter().scan(0, |time, step| {
                *time += step;
                Some(*time)
            });
            let readings = times.enumerate().map(|(i, time)| Reading {
                time,
                celsius: i as f64,
                origin: "",
            });
            readings.collect()
        })
    }

    /// Readings, and the times where the live input begins and the storage ends. Often these are times
    /// of readings, so that some of them are at the place where the two meet.
    fn inputs() -> impl Strategy<Value = (Vec<Reading>, u64, u64)> {
        readings().prop_flat_map(|all| {
            let mut times: Vec<_> = all.iter().map(|r| r.time).collect();
            times.push(0);
            let time = prop_oneof![0..40_u64, prop::sample::select(times)].boxed();
            let both = prop_oneof![
                (time.clone(), time.clone()),
                time.prop_map(|time| (time, time)),
            ];
            (Just(all), both).prop_map(|(all, (from, to))| (all, from, to))
        })
    }

    /// Gives the readings with a pause of so many steps before each.
    fn slowly(readings: Vec<Reading>, pause: u32) -> impl Stream<Item = Reading> + Send + 'static {
        stream::unfold(readings.into_iter(), move |mut left| async move {
            tokio::time::sleep(STEP * pause).await;
            Some((left.next()?, left))
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// The live input may have only some of the readings at the time where it begins.
        #[test]
        fn every_reading_comes_once_or_the_program_says_that_some_are_missing(
            (all, live_from, complete_to) in inputs(),
            seen_at_live_from in 0..4_usize,
            pauses in (0..3_u32, 0..3_u32, 0..30_u32),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let first_after = all.partition_point(|r| r.time <= live_from);
            let first_at = all.partition_point(|r| r.time < live_from);
            let first_live = first_after.saturating_sub(seen_at_live_from).max(first_at);
            let live = slowly(all[first_live..].to_vec(), pauses.0);
            let stored = all.iter().filter(|r| r.time <= complete_to).cloned().collect();
            let stored = slowly(stored, pauses.1);

            let result = runtime.block_on(async {
                let open_live = async { Ok((live, live_from)) };
                let read_storage = async {
                    tokio::time::sleep(STEP * pauses.2).await;
                    Ok((stored, complete_to))
                };
                let readings = stored_to_live(open_live, read_storage).await?;
                Ok::<Vec<_>, BoxError>(readings.try_collect().await?)
            });
            if complete_to < live_from {
                let text = "records are missing between the stored and the live part";
                prop_assert_eq!(result.unwrap_err().to_string(), text);
            } else {
                prop_assert_eq!(result.unwrap(), all);
            }
        }
    }

    /// Three readings have the time where the parts meet, and the live input has only the last of them.
    #[tokio::test]
    async fn readings_at_the_meeting_point_come_once() {
        let all = [(1, 1.0), (3, 2.0), (3, 3.0), (3, 4.0), (5, 5.0)];
        let all = all.map(|(time, celsius)| Reading {
            time,
            celsius,
            origin: "",
        });
        let live = stream::iter(all[3..].to_vec());
        let stored = stream::iter(all[..4].to_vec());
        let readings = stored_to_live(async { Ok((live, 3)) }, async { Ok((stored, 3)) });
        let readings: Vec<_> = readings.await.unwrap().try_collect().await.unwrap();
        assert_eq!(readings, all);
    }

    #[test]
    fn the_program_gives_every_reading_once() {
        main().unwrap();
    }

    /// The live input collects while the storage is read, and there is not room for all of it.
    #[tokio::test(start_paused = true)]
    async fn a_storage_that_takes_too_long_ends_in_an_error_after_the_accepted_readings() {
        let open_live = async { Ok((stream::iter((1..).map(|time| reading(time, "live"))), 0)) };
        let read_storage = async {
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok((
                stream::iter((0..=10).map(|time| reading(time, "stored"))),
                10,
            ))
        };
        let mut readings = stored_to_live(open_live, read_storage).await.unwrap();
        for time in 0..=10_000 {
            let origin = if time <= 10 { "stored" } else { "live" };
            let expected = reading(time, origin);
            assert_eq!(readings.try_next().await.unwrap(), Some(expected));
        }
        let error: Error = readings.try_next().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
        assert_eq!(error.key(), Some("10001"));
    }
}
