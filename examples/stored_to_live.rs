//! Goes from stored readings to live ones, without a gap and without repeats.
//!
//! ```sh
//! cargo run --example stored_to_live --features tokio
//! ```
//!
//! The sensor and its storage are made up. The sensor takes a reading every second. The program starts
//! three seconds later, and needs two more to read the storage.

use std::time::Duration;

use futures::stream::{self, Stream, TryStreamExt};
use potok::prelude::*;
use potok::{BoxError, Source};
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq)]
struct Reading {
    /// In seconds.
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
/// to and including the time next to it.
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

const SECOND: Duration = Duration::from_secs(1);

/// What the made-up sensor measures at this time.
fn reading(time: u64, origin: &'static str) -> Reading {
    let celsius = 20.0 + time as f64 / 2.0;
    Reading {
        time,
        celsius,
        origin,
    }
}

/// The readings from now on, each at its own time.
async fn open_live(start: Instant) -> Opened<impl Stream<Item = Reading> + Send + 'static> {
    let live_from = start.elapsed().as_secs();
    println!("The live input has every reading after second {live_from}.");
    let next = move |time| async move {
        tokio::time::sleep_until(start + SECOND * time as u32).await;
        Some((reading(time, "live"), time + 1))
    };
    Ok((stream::unfold(live_from + 1, next), live_from))
}

/// All readings so far. It takes two seconds to find them.
async fn read_storage(start: Instant) -> Opened<impl Stream<Item = Reading>> {
    tokio::time::sleep(2 * SECOND).await;
    let complete_to = start.elapsed().as_secs();
    println!("The storage has every reading up to second {complete_to}.");
    let readings = (0..=complete_to).map(|time| reading(time, "stored"));
    Ok((stream::iter(readings), complete_to))
}

// The clock is paused: when all tasks wait, it goes on to the next moment at once. So the program needs
// no time and always prints the same. It works in the same way without `start_paused`.
#[tokio::main(flavor = "current_thread", start_paused = true)]
async fn main() -> Result<(), BoxError> {
    let start = Instant::now();
    tokio::time::sleep(3 * SECOND).await;

    let mut readings = stored_to_live(open_live(start), read_storage(start)).await?;
    for expected in 0..10 {
        let reading = readings.try_next().await?;
        let reading = reading.expect("the live input has no end");
        assert_eq!(reading.time, expected, "one is missing or came twice");
        let (celsius, origin) = (reading.celsius, reading.origin);
        println!("second {expected}: {celsius:.1} °C, {origin}");
    }
    println!("Every reading from second 0 to 9 came once.");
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

    /// Gives the readings with a pause of so many seconds before each.
    fn slowly(readings: Vec<Reading>, pause: u32) -> impl Stream<Item = Reading> + Send + 'static {
        stream::unfold(readings.into_iter(), move |mut left| async move {
            tokio::time::sleep(SECOND * pause).await;
            Some((left.next()?, left))
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// The live input may have only some of the readings at the time where it begins.
        #[test]
        fn every_reading_comes_once_or_the_program_says_that_some_are_missing(
            all in readings(),
            live_from in 0..40_u64,
            seen_at_live_from in 0..4_usize,
            complete_to in 0..40_u64,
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
                    tokio::time::sleep(SECOND * pauses.2).await;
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
