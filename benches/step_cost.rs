//! What a step costs, and when a buffer pays off.
//!
//! ```text
//! cargo bench --features tokio --bench step_cost
//! ```
//!
//! All variants run in turn, many rounds in a row, so a change in the load of the machine reaches
//! all of them. Compare only numbers of the same run.

use std::future::Future;
use std::hint::black_box;
use std::pin::Pin;
use std::time::{Duration, Instant};

use futures::stream;
use futures::{StreamExt, TryStreamExt};
use potok::prelude::*;
use tokio::runtime::{Builder, Runtime as Tokio};

const ROUNDS: usize = 15;
/// How long one measurement of one variant takes.
const TARGET: Duration = Duration::from_millis(15);
const BATCH: usize = 64;

type Task = Pin<Box<dyn Future<Output = u64> + Send>>;

struct Variant {
    name: String,
    /// Sends this many records through the variant and returns something that depends on them.
    run: Box<dyn Fn(u64) -> Task>,
}

fn variant<F>(name: impl Into<String>, run: impl Fn(u64) -> F + 'static) -> Variant
where
    F: Future<Output = u64> + Send + 'static,
{
    Variant {
        name: name.into(),
        run: Box::new(move |records| Box::pin(run(records))),
    }
}

/// The median, with the quarter below and the one above it.
fn quarters(mut values: Vec<f64>) -> [f64; 3] {
    values.sort_by(f64::total_cmp);
    [1, 2, 3].map(|part| values[(values.len() - 1) * part / 4])
}

/// The sender and the reader run on worker threads, as they would in a program.
fn time(runtime: &Tokio, variant: &Variant, records: u64) -> Duration {
    let task = (variant.run)(records);
    let task = async {
        let start = Instant::now();
        black_box(task.await);
        start.elapsed()
    };
    runtime.block_on(async { tokio::spawn(task).await.unwrap() })
}

/// Nanoseconds per record for each variant and round.
fn measure(runtime: &Tokio, variants: &[Variant]) -> Vec<Vec<f64>> {
    let records: Vec<u64> = variants
        .iter()
        .map(|variant| {
            let mut records = 256;
            loop {
                let elapsed = time(runtime, variant, records);
                if elapsed > TARGET / 4 {
                    let scale = TARGET.as_secs_f64() / elapsed.as_secs_f64();
                    return ((records as f64 * scale) as u64).max(16);
                }
                records *= 4;
            }
        })
        .collect();
    let mut samples = vec![Vec::new(); variants.len()];
    for round in 0..ROUNDS {
        for step in 0..variants.len() {
            // Another variant starts each round, so none always runs after the same one.
            let index = (step + round) % variants.len();
            let elapsed = time(runtime, &variants[index], records[index]);
            samples[index].push(elapsed.as_nanos() as f64 / records[index] as f64);
        }
    }
    samples
}

/// A record of `WORDS * 8` bytes.
#[derive(Clone)]
struct Record<const WORDS: usize>([u64; WORDS]);

fn records<const W: usize>(count: u64) -> impl Iterator<Item = Record<W>> + Send {
    (0..count).map(|x| black_box(Record([x; W])))
}

/// A very small step.
fn step<const W: usize>(mut record: Record<W>) -> Record<W> {
    record.0[0] = record.0[0].wrapping_mul(31).wrapping_add(7);
    record
}

async fn total<const W: usize>(
    records: Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = Record<W>>>,
) -> u64 {
    let mut total = 0_u64;
    records
        .sink(|record| total = total.wrapping_add(black_box(record).0[0]))
        .await
        .unwrap();
    total
}

fn small_steps<const W: usize>() -> Vec<Variant> {
    let source = |count| stream::iter(records::<W>(count));
    let mut variants = vec![
        variant("plain loop", |count| async move {
            let mut total = 0_u64;
            for record in records::<W>(count) {
                total = total.wrapping_add(black_box(step(step(step(record)))).0[0]);
            }
            total
        }),
        variant("3 `map`, `futures` alone", move |count| async move {
            let steps = source(count).map(step).map(step).map(step);
            steps
                .fold(0_u64, async |t, r| t.wrapping_add(black_box(r).0[0]))
                .await
        }),
        variant("3 `map`", move |count| {
            total(source(count).pipeline().map(step).map(step).map(step))
        }),
        variant("3 `map`, read in a loop", move |count| async move {
            let mut records = source(count).pipeline().map(step).map(step).map(step);
            let mut total = 0_u64;
            while let Some(record) = records.try_next().await.unwrap() {
                total = total.wrapping_add(black_box(record).0[0]);
            }
            total
        }),
        variant("3 `map`, `into_events`", move |count| async move {
            let records = source(count).pipeline().map(step).map(step).map(step);
            let mut events = records.into_events();
            let mut total = 0_u64;
            while let Some(event) = events.try_next().await.unwrap() {
                if let Event::Record(_, record) = event {
                    total = total.wrapping_add(black_box(record).0[0]);
                }
            }
            total
        }),
        variant("3 `map` in a `graph`", move |count| {
            total(
                source(count)
                    .pipeline()
                    .graph(|r| r.map(step).map(step).map(step)),
            )
        }),
        variant("`graph` that splits and joins", move |count| {
            total(source(count).pipeline().graph(|r| {
                r.map(step)
                    .combine_latest(r.map(|r| r.0[0]))
                    .map(|(mut record, x)| {
                        record.0[0] ^= x;
                        record
                    })
            }))
        }),
    ];
    for room in [1, 16, 1000] {
        variants.push(variant(
            format!("3 `map`, 1 `buffer({room})`"),
            move |count| {
                total(
                    source(count)
                        .pipeline()
                        .map(step)
                        .buffer(room)
                        .map(step)
                        .map(step),
                )
            },
        ));
    }
    for room in [1, 16, 1000] {
        variants.push(variant(
            format!("3 `map`, 3 `buffer({room})`"),
            move |count| {
                let first = source(count)
                    .pipeline()
                    .buffer(room)
                    .map(step)
                    .buffer(room)
                    .map(step);
                total(first.buffer(room).map(step))
            },
        ));
    }
    for room in [1, 16] {
        let name = format!("3 `map`, 1 `buffer({room})` of batches of {BATCH}");
        variants.push(variant(name, move |count| {
            let batches = source(count)
                .map(step)
                .chunks(BATCH)
                .pipeline()
                .buffer(room);
            total(batches.flatten().map(step).map(step))
        }));
    }
    // The two ways to run an async function for several records at a time.
    variants.push(variant(
        "async function, 8 at a time, same task",
        move |count| total(source(count).map(async |r| step(r)).buffered(8).pipeline()),
    ));
    variants.push(variant(
        "async function, 8 at a time, own tasks",
        move |count| {
            let tasks = source(count)
                .map(|r| tokio::spawn(async move { step(r) }))
                .buffered(8);
            total(tasks.map(Result::unwrap).pipeline())
        },
    ));
    variants
}

/// An input whose keys are `start`, `start + distance` and so on.
fn input(
    count: u64,
    start: u64,
    distance: u64,
) -> Pipeline<impl potok::Source<Key = u64, Record = u64> + Send> {
    let records = (0..count / distance).map(move |x| black_box(x * distance + start));
    stream::iter(records).keyed(|x| *x)
}

fn inputs<const N: usize>(
    count: u64,
) -> [Pipeline<impl potok::Source<Key = u64, Record = u64> + Send>; N] {
    std::array::from_fn(|start| input(count, start as u64, N as u64))
}

/// Reads a list of records once.
fn xor(records: Vec<u64>) -> u64 {
    records.into_iter().fold(0, |all, x| all ^ x)
}

/// The function against a source that is a stream already, and lists against methods.
fn functions_and_lists() -> Vec<Variant> {
    let source = |count| stream::iter((0..count).map(black_box)).pipeline();
    vec![
        variant("no function", move |count| sum(source(count))),
        variant("`stream` that sends the same records", |count| {
            sum(potok::stream(async move |out| {
                for x in 0..count {
                    out.send(black_box(x)).await;
                }
                Ok(())
            }))
        }),
        variant("`try_map`", move |count| {
            sum(source(count).try_map(|x| {
                if x == u64::MAX {
                    Err("too large")
                } else {
                    Ok(x)
                }
            }))
        }),
        variant("`try_map` with `on_error`, no record fails", move |count| {
            let checked = source(count).try_map(|x| {
                if x == u64::MAX {
                    Err("too large")
                } else {
                    Ok(x)
                }
            });
            sum(checked.on_error(|_| Ok(None)))
        }),
        variant("no function, `boxed`", move |count| {
            sum(source(count).boxed())
        }),
        variant("`a.merge(b)`", |count| {
            let [a, b] = inputs(count);
            sum(a.merge(b))
        }),
        variant("`merge([a, b])`", |count| sum(merge(inputs::<2>(count)))),
        variant("`merge` of 8", |count| sum(merge(inputs::<8>(count)))),
        variant("`sort_by_time`, records up to 7 late", |count| {
            // 7, 6 .. 0, 15, 14 .. 8 and so on.
            let records = (0..count).map(|x| black_box(x ^ 7));
            sum(stream::iter(records).pipeline().sort_by_time(|x| *x, 7, 16))
        }),
        variant("`window` of 16 records, `accumulate`", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            sum(records
                .window(16)
                .accumulate(0, |sum, x| *sum ^= x)
                .map(|w| w.value))
        }),
        variant("the same, `every` 4 records", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            let windows = records.window(16).every(4);
            sum(windows.accumulate(0, |sum, x| *sum ^= x).map(|w| w.value))
        }),
        variant("the same `window` in a `graph`", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            sum(records.graph(|r| {
                let windows = r.window(16).accumulate(0, |sum, x| *sum ^= x);
                windows.map(|w| w.value)
            }))
        }),
        variant("`window` of 16 and of 80 records in a `graph`", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            sum(records.graph(|r| {
                let short = r.window(16).accumulate(0, |sum, x| *sum ^= x);
                let long = r.window(80).accumulate(0, |sum, x| *sum ^= x);
                short.with_latest_from(long).map(|(a, b)| a.value ^ b.value)
            }))
        }),
        variant("`chunks` of 16 records", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.chunks(16).map(xor))
        }),
        variant("`chunks` of 16 records, in a `graph`", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.graph(|r| r.chunks(16).map(xor)))
        }),
        variant("`sliding` over 16 records", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.sliding(16).map(xor))
        }),
        variant("`sliding` over 16 records, in a `graph`", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.graph(|r| r.sliding(16).map(xor)))
        }),
        variant("`accumulate`", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.accumulate(0, |sum, x| *sum ^= x))
        }),
        variant("`group_by` 100 groups, `accumulate`", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            let groups = records.group_by(|x| x % 100, 100);
            sum(groups.accumulate(0, |sum, x| *sum ^= x).map(|g| g.1))
        }),
        variant("the same in a `graph`", |count| {
            let records = stream::iter((0..count).map(black_box)).pipeline();
            sum(records.graph(|r| {
                let groups = r.group_by(|x| x % 100, 100);
                groups.accumulate(0, |sum, x| *sum ^= x).map(|g| g.1)
            }))
        }),
        variant("`group_by` 100 groups, `idle`, `accumulate`", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            let groups = records.group_by(|x| x % 100, 100).idle(1000);
            sum(groups.accumulate(0, |sum, x| *sum ^= x).map(|g| g.1))
        }),
        variant("`group_by` 100 groups, `window` of 16 records", |count| {
            let records = stream::iter((0..count).map(black_box)).keyed(|x| *x);
            let windows = records.group_by(|x| x % 100, 100).window(1600);
            sum(windows
                .accumulate(0, |sum, x| *sum ^= x)
                .map(|(_, w)| w.value))
        }),
        // Half of the records come from each input, so there is one result for two records.
        variant("`a.join_as_of(b)`", |count| {
            let [b, a] = inputs(count);
            sum(a.join_as_of(b).map(|(a, b)| a ^ b))
        }),
        variant("`a.union(b)`", |count| {
            let [a, b] = inputs(count);
            sum(a.union(b))
        }),
        variant("`union([a, b])`", |count| sum(union(inputs::<2>(count)))),
        variant("`union` of 8", |count| sum(union(inputs::<8>(count)))),
    ]
}

/// Keeps the processor busy.
fn work(mut x: u64, turns: u64) -> u64 {
    for _ in 0..turns {
        x = black_box(x.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(23));
    }
    x
}

fn nanos_per_turn() -> f64 {
    let turns = 200_000;
    let sample = || {
        let start = Instant::now();
        black_box(work(1, turns));
        start.elapsed().as_nanos() as f64 / turns as f64
    };
    (0..50).map(|_| sample()).fold(f64::INFINITY, f64::min)
}

/// Two steps, one after the other or with a buffer between them.
fn two_steps(
    first: impl Fn(u64) -> u64 + Clone + Send + 'static,
    second: impl Fn(u64) -> u64 + Clone + Send + 'static,
) -> Vec<Variant> {
    let first = move |count| stream::iter(0..count).map(first.clone());
    let alone = (first.clone(), second.clone());
    let mut variants = vec![variant("no buffer", move |count| {
        let (first, second) = alone.clone();
        sum(first(count).pipeline().map(second))
    })];
    for room in [1, 16, 1000] {
        let (first, second) = (first.clone(), second.clone());
        variants.push(variant(format!("`buffer({room})`"), move |count| {
            sum(first(count).pipeline().buffer(room).map(second.clone()))
        }));
    }
    variants.push(variant(format!("batches of {BATCH}"), move |count| {
        let batches = first(count).pipeline().chunks(BATCH).buffer(4);
        sum(batches.flatten().map(second.clone()))
    }));
    variants
}

#[derive(Clone)]
struct Reading {
    time: u64,
    value: f64,
}

/// Means over three lengths that meet, and a running value over the result.
fn trend(reading: Handle<'_, u64, Reading>) -> Handle<'_, u64, u64> {
    let mean = |length| {
        let window = reading.window(length);
        let window = window.accumulate((0.0, 0_u32), |(sum, count), r| {
            *sum += r.value;
            *count += 1;
        });
        window.map(|w| w.value.0 / f64::from(w.value.1))
    };
    let (short, middle, long) = (mean(10), mean(60), mean(300));
    let trend = short
        .with_latest_from(middle)
        .with_latest_from(long)
        .map(|((short, middle), long)| 2.0 * short - middle - long);
    trend
        .accumulate(0.0, |smooth, x| *smooth += (x - *smooth) * 0.1)
        .map(f64::to_bits)
}

/// The state of one window in the plain code.
struct Mean {
    length: u64,
    end: u64,
    sum: f64,
    count: u32,
}

impl Mean {
    fn new(length: u64) -> Self {
        Self {
            length,
            end: 0,
            sum: 0.0,
            count: 0,
        }
    }

    fn end_by(&mut self, time: u64) -> Option<f64> {
        if self.count == 0 || self.end > time {
            return None;
        }
        let mean = self.sum / f64::from(self.count);
        (self.sum, self.count) = (0.0, 0);
        Some(mean)
    }

    fn add(&mut self, reading: &Reading) {
        if self.count == 0 {
            self.end = (reading.time / self.length + 1) * self.length;
        }
        self.sum += reading.value;
        self.count += 1;
    }
}

/// The same as [`trend`] in plain code. It relies on lengths that divide one another.
struct Plain {
    short: Mean,
    middle: Mean,
    long: Mean,
    latest: (Option<f64>, Option<f64>),
    smooth: f64,
}

impl Plain {
    fn new() -> Self {
        Self {
            short: Mean::new(10),
            middle: Mean::new(60),
            long: Mean::new(300),
            latest: (None, None),
            smooth: 0.0,
        }
    }

    fn end_by(&mut self, time: u64) -> Option<u64> {
        self.latest.0 = self.middle.end_by(time).or(self.latest.0);
        self.latest.1 = self.long.end_by(time).or(self.latest.1);
        let short = self.short.end_by(time)?;
        let (middle, long) = (self.latest.0?, self.latest.1?);
        self.smooth += (2.0 * short - middle - long - self.smooth) * 0.1;
        Some(self.smooth.to_bits())
    }

    fn add(&mut self, reading: &Reading) -> Option<u64> {
        let result = self.end_by(reading.time);
        self.short.add(reading);
        self.middle.add(reading);
        self.long.add(reading);
        result
    }

    fn finish(mut self) -> Option<u64> {
        self.end_by(self.short.end)
    }
}

/// A pipeline as a program could have it, against plain code with the same result. Each record also
/// takes so many turns of [`work`].
fn graph_and_plain(turns: u64) -> Vec<Variant> {
    let readings = move |count| {
        (0..count).map(move |time| {
            let value = work(time, turns) % 97;
            black_box(Reading {
                time,
                value: value as f64,
            })
        })
    };
    vec![
        variant("a loop without streams", move |count| async move {
            let (mut plain, mut sum) = (Plain::new(), 0_u64);
            for reading in readings(count) {
                sum = sum.wrapping_add(plain.add(&reading).unwrap_or(0));
            }
            sum.wrapping_add(plain.finish().unwrap_or(0))
        }),
        variant("a loop that reads a pipeline", move |count| async move {
            let (mut plain, mut sum) = (Plain::new(), 0_u64);
            let mut readings = stream::iter(readings(count)).keyed(|r| r.time);
            while let Some(reading) = readings.try_next().await.unwrap() {
                sum = sum.wrapping_add(plain.add(&reading).unwrap_or(0));
            }
            sum.wrapping_add(plain.finish().unwrap_or(0))
        }),
        variant("`graph`", move |count| {
            sum(stream::iter(readings(count)).keyed(|r| r.time).graph(trend))
        }),
    ]
}

async fn sum<K: potok::Key>(records: Pipeline<impl potok::Source<Key = K, Record = u64>>) -> u64 {
    let mut sum = 0_u64;
    records.sink(|x| sum = sum.wrapping_add(x)).await.unwrap();
    sum
}

fn print_variants(runtime: &Tokio, variants: &[Variant]) {
    println!("| Variant | ns per record | Middle half of the rounds |\n|---|---:|---:|");
    for (variant, times) in variants.iter().zip(measure(runtime, variants)) {
        let [low, median, high] = quarters(times);
        println!("| {} | {median:.1} | {low:.1} to {high:.1} |", variant.name);
    }
}

/// The parts of a time in each round, as the median and the quarters.
fn share(part: impl Fn(usize) -> f64) -> String {
    let [low, median, high] = quarters((0..ROUNDS).map(part).collect());
    format!("{median:.2} ({low:.2} to {high:.2})")
}

fn print_two_steps(runtime: &Tokio, name: &str, variants: &[Variant]) {
    let samples = measure(runtime, variants);
    let cell = |times: &Vec<f64>| {
        let [_, median, _] = quarters(times.clone());
        let share = share(|round| times[round] / samples[0][round]);
        format!("{:.2} µs, {share}", median / 1000.0)
    };
    let cells: Vec<_> = samples.iter().map(cell).collect();
    println!("| {name} | {} |", cells.join(" | "));
}

fn print_graph_and_plain(runtime: &Tokio, nanos: f64, turns: u64) {
    let variants = graph_and_plain(turns);
    for count in [0, 1, 299, 300, 301, 12_345] {
        let result = |variant: &Variant| runtime.block_on((variant.run)(count));
        let results: Vec<_> = variants.iter().map(result).collect();
        assert!(results.iter().all(|r| *r == results[0]), "{results:?}");
    }
    let samples = measure(runtime, &variants);
    let cell = |times: &Vec<f64>| {
        let [low, median, high] = quarters(times.clone());
        format!("{median:.1} ({low:.1} to {high:.1})")
    };
    let cells: Vec<_> = samples.iter().map(cell).collect();
    let part = share(|round| 1.0 - samples[1][round] / samples[2][round]);
    println!("| {nanos} ns | {} | {part} |", cells.join(" | "));
}

fn main() {
    let two = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let one = Builder::new_current_thread().build().unwrap();

    println!("## Two steps with a buffer between them, two worker threads\n");
    println!(
        "Median time per record, then its share of the time without a buffer in the same round,"
    );
    println!("with the quarters. For equal steps, 0.50 would be perfect.\n");
    println!("| Steps | no buffer | `buffer(1)` | `buffer(16)` | `buffer(1000)` | batches |");
    println!("|---|---:|---:|---:|---:|---:|");
    let turn = nanos_per_turn();
    let turns = |nanos: f64| (nanos / turn) as u64;
    let equal = [100.0, 250.0, 500.0, 1e3, 2e3, 5e3, 1e4, 2e4].map(|nanos| (nanos, nanos));
    let light_first = [(1e3, 5e3), (2e3, 5e3), (2e3, 2e4), (5e3, 2e4), (1e4, 2e4)];
    let light_last = light_first.map(|(light, heavy)| (heavy, light));
    for (first, second) in [&equal[..], &light_first, &light_last].concat() {
        let name = format!("{:.2} µs, then {:.2} µs", first / 1e3, second / 1e3);
        let (first, second) = (turns(first), turns(second));
        let variants = two_steps(move |x| work(x, first), move |x| work(x, second));
        print_two_steps(&two, &name, &variants);
    }
    // Needs a thread but no processor, so other programs on the machine disturb it less.
    let hold = |x| {
        std::thread::sleep(Duration::from_micros(200));
        x
    };
    print_two_steps(
        &two,
        "both hold their thread for 200 µs",
        &two_steps(hold, hold)[..4],
    );

    println!("\n## Three windows that meet and a running value, one thread\n");
    println!(
        "Nanoseconds per record. The share is what `graph` adds to a loop that reads a pipeline,"
    );
    println!("as a part of its own time in the same round.\n");
    println!("| Other work per record | loop | loop over a pipeline | `graph` | share |");
    println!("|---|---:|---:|---:|---:|");
    for nanos in [0.0, 100.0, 300.0, 1e3, 3e3] {
        print_graph_and_plain(&one, nanos, turns(nanos));
    }

    for (name, runtime) in [("two worker threads", &two), ("one thread", &one)] {
        println!("\n## Very small steps, {name}");
        println!("\nRecords of 8 bytes\n");
        print_variants(runtime, &small_steps::<1>());
        println!("\nRecords of 256 bytes\n");
        print_variants(runtime, &small_steps::<32>());
        println!("\nFunctions and lists, records of 8 bytes\n");
        print_variants(runtime, &functions_and_lists());
    }
}
