<p align="center">
  <img src="docs/images/emblem.png" width="96" height="96" alt="potok emblem: the letter p, with a stem of moving records and a round stream">
</p>

<h1 align="center">potok</h1>

<p align="center"><strong>Combine and summarize streams of data in async Rust, with code that reads from top to bottom.</strong></p>

<p align="center"><sub>Rust 1.85+ · async · futures::Stream · Tokio (optional)</sub></p>

<p align="center"><a href="#quickstart"><strong>Quickstart</strong></a> &nbsp;·&nbsp; <a href="#more-examples">Examples</a> &nbsp;·&nbsp; <a href="#what-works-today">What&nbsp;works&nbsp;today</a> &nbsp;·&nbsp; <a href="#limitations">Limitations</a> &nbsp;·&nbsp; <a href="docs/spec.md">Specification</a></p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/images/overview-light.png">
    <img src="docs/images/overview-light.png" width="600" alt="Two streams, temperature and humidity, flow into one potok pipeline. It joins them by time, changes each record and summarizes each minute. Your code reads one result per minute.">
  </picture>
</p>

<div align="center">

| Any runtime | Event time | Set limits | Safe Rust |
| :---: | :---: | :---: | :---: |
| Tokio is optional | not arrival time | for every buffer | no unsafe code |

</div>

> [!NOTE]
> **This is a preliminary version.** The interface may still change, and there is no release on crates.io
> yet. The programs on this page work with the code in `main`. The [specification](docs/spec.md) also
> describes operators that are [still to come](#roadmap).

## What is it for?

Many programs have to make sense of several things that happen at the same time: sensor readings,
messages, user actions, answers from other services. Each arrives at its own pace. The useful result often
depends on more than one of them, and on what came before.

Written by hand, this turns into tasks, channels, locks and timers. With potok it is a pipeline. It helps
when

- **several streams belong together**, such as the temperature and the humidity of the same room
- **results are about periods of time**, such as an average for each minute
- **each device, user or city needs its own state**, such as a running total
- **the same code runs on live and on stored data**, and should give the same result

For one stream and a few simple steps, the [`futures`](https://docs.rs/futures) crate is enough.

*Potok* (поток) is the word for "stream" in Bulgarian and several other Slavic languages.

## Quickstart

You need [Rust](https://rustup.rs) 1.85 or newer. Make a new program and add potok from this repository:

```sh
cargo new comfort
cd comfort
cargo add potok --git https://github.com/obecto/potok
cargo add futures
```

Put this into `src/main.rs`. It joins two sensors by time and gives one average for each minute:

```rust
use futures::{TryStreamExt, executor::block_on, stream::iter};
use potok::prelude::*;

fn feels_like(celsius: f64, percent: f64) -> f64 {
    celsius + (percent - 40.0) / 10.0 // a made-up rule
}

fn main() -> Result<(), potok::Error> {
    // Each reading is (second, value). Any async stream can take the place of `iter`.
    let celsius = iter([(0, 20.0), (25, 22.0), (50, 23.0), (70, 23.0), (95, 25.0)]);
    let percent = iter([(0, 40.0), (30, 50.0), (65, 60.0)]);

    let mut minutes = celsius
        .keyed(|r| r.0) // the time of a reading
        .join_as_of(percent.keyed(|r| r.0)) // the humidity at that time
        .map(|((_, celsius), (_, percent))| feels_like(celsius, percent))
        .window(60_u32) // one minute
        .records(100) // of at most 100 readings
        .map(|w| (w.start, w.value.iter().sum::<f64>() / w.value.len() as f64));

    block_on(async {
        while let Some((start, average)) = minutes.try_next().await? {
            println!("from second {start}: feels like {average:.1} °C");
        }
        Ok(())
    })
}
```

Then `cargo run` prints:

```text
from second 0: feels like 22.0 °C
from second 60: feels like 26.0 °C
```

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/time-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/images/time-light.png">
    <img src="docs/images/time-light.png" width="600" alt="Joined by time, on an axis from second 0 to 120. The temperature has readings at 0, 25, 50, 70 and 95. Each humidity value holds until the next one: 40 % from 0, 50 % from 30 and 60 % from 65. The first minute feels like 22 degrees, the second like 26.">
  </picture>
</p>

It does not matter which sensor is faster. The time in the readings decides.

## More examples

Each one is a complete program for `src/main.rs`.

### Keep state for each group

`group_by` gives the next step separate state for each group, here for up to 100 cities:

```rust
use futures::{TryStreamExt, executor::block_on, stream::iter};
use potok::prelude::*;

fn main() -> Result<(), potok::Error> {
    let rain = iter([("Sofia", 2), ("Varna", 1), ("Sofia", 3)]).pipeline();
    let mut totals = rain
        .group_by(|r| r.0, 100)
        .accumulate(0, |total, r| *total += r.1);

    block_on(async {
        while let Some((city, total)) = totals.try_next().await? {
            println!("{city}: {total} mm so far");
        }
        Ok(())
    })
}
```

```text
Sofia: 2 mm so far
Varna: 1 mm so far
Sofia: 5 mm so far
```

### Use one input twice

In a `graph`, all branches see each record together, so their results always match:

```rust
use futures::{TryStreamExt, executor::block_on, stream::iter};
use potok::prelude::*;

fn main() -> Result<(), potok::Error> {
    // The lowest and the highest temperature of each day.
    let days = iter([(3, 8), (5, 6), (4, 9)]).pipeline();
    let ranges = days.graph(|day| {
        let low = day.map(|d| d.0);
        let high = day.map(|d| d.1);
        low.combine_latest(high).map(|(low, high)| high - low)
    });

    let ranges: Vec<i32> = block_on(ranges.try_collect())?;
    println!("{ranges:?}");
    Ok(())
}
```

```text
[5, 1, 5]
```

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/graph-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/images/graph-light.png">
    <img src="docs/images/graph-light.png" width="600" alt="Branches stay together. The day with the values 3 and 8 goes into two branches. One takes the low value 3, the other the high value 8. They meet again as one pair, 3 and 8, and the result is the range 5.">
  </picture>
</p>

### Ask a service for each record

`map_async` runs several calls at the same time, here up to four. The results keep the order of the records:

```rust
use futures::{TryStreamExt, executor::block_on, stream::iter};
use potok::prelude::*;

async fn city_of(sensor: u32) -> &'static str {
    // A real program would ask a database here.
    if sensor < 10 { "Sofia" } else { "Varna" }
}

fn main() -> Result<(), potok::Error> {
    let sensors = iter([7, 12, 8]).pipeline();
    let cities = sensors.map_async(city_of, 4);

    let cities: Vec<_> = block_on(cities.try_collect())?;
    println!("{cities:?}");
    Ok(())
}
```

```text
["Sofia", "Varna", "Sofia"]
```

### Write your own step

If no operator fits, write an async function that reads and sends. The result is a stream like any other:

```rust
use futures::{TryStreamExt, executor::block_on, stream::iter};
use potok::prelude::*;

fn main() -> Result<(), potok::Error> {
    let mut celsius = iter([20, 24, 23, 29]).pipeline();
    let jumps = stream(async move |out| {
        let mut last = None;
        while let Some(now) = celsius.try_next().await? {
            if last.is_some_and(|last| now - last > 3) {
                out.send(format!("jump to {now} °C")).await;
            }
            last = Some(now);
        }
        Ok(())
    });

    let jumps: Vec<String> = block_on(jumps.try_collect())?;
    println!("{jumps:?}");
    Ok(())
}
```

```text
["jump to 24 °C", "jump to 29 °C"]
```

### Let two parts run side by side

`buffer` runs the steps before it in a task of their own. This one uses Tokio:

```sh
cargo add potok --git https://github.com/obecto/potok --features tokio
cargo add tokio --features macros,rt-multi-thread
```

```rust
use futures::stream::iter;
use potok::prelude::*;

#[tokio::main]
async fn main() -> Result<(), potok::Error> {
    iter(1..=4)
        .pipeline()
        .map(|n| n * n) // runs in its own task
        .buffer(2) // at most two results wait here
        .sink(|square| println!("{square}"))
        .await
}
```

```text
1
4
9
16
```

## How it works

**New data moves it.** A record that arrives wakes the pipeline up and goes forward through it. Nothing
checks for updates on a timer.

**It fits into async Rust.** Inputs and outputs are streams of the type
[`futures::Stream`](https://docs.rs/futures/latest/futures/stream/trait.Stream.html), so potok works with
the libraries you already use.

**Time comes from the data.** Windows, `merge` and `join_as_of` use the time in the records, not the time of
their arrival. That is why they give the same result for stored data as for live data.

**A slow step slows its source.** A full buffer makes the steps before it wait, so memory stays bounded and
no record is dropped because of load. `watch` shows how full each buffer is while the pipeline runs.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/flow-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/images/flow-light.png">
    <img src="docs/images/flow-light.png" width="600" alt="A slow step slows its source. Records go from any futures stream through your steps into a buffer with a limit, and from there to your code. When the buffer is full, the steps and the source wait.">
  </picture>
</p>

**Errors say where they happened.** An error names the operator, its place in your program and, if there is
one, the time of the record. The results before it come out first.

## What works today

| Task | Operators |
| :--- | :--- |
| **Start** | `pipeline`, `keyed`, `from_events`, `try_from_events`, `stream` |
| **Change** | `map`, `try_map`, `map_async`, `try_map_async`, `flatten`, `accumulate`, `on_error` |
| **Select** | `filter`, `filter_map`, `take`, `take_while`, `take_until`, `skip`, `skip_while`, `changes`, `unique` |
| **Group** | `group_by`, `chunks`, `sliding`, `window`, `session` |
| **Combine** | `merge`, `union`, `concat`, `join_as_of`, `combine_latest`, `with_latest_from`, `graph` |
| **Order** | `sort_by_time`, `sort_events`, `on_late` |
| **Repeat** a failed call | `retry`, `retry_on` |
| **Run** | `sink`, `buffer`, `buffer_on`, `live_buffer`, `live_buffer_on`, `watch` |

The documentation describes them all, most with an example. To read it, run
`cargo doc --open -p potok` in your program.

## Limitations

- The interface may change between versions.
- potok works in memory, inside one program. It does not store data, and a pipeline that is stopped starts
  again from nothing.
- There are no adapters for particular systems. You bring the stream.
- Joins and windows need records in the order of their time. `sort_by_time` puts late ones in place, up to
  a limit you choose.
- A live source cannot wait. Give it a `live_buffer`: if a record waits too long for room there, the stream
  ends with an error instead of losing records unnoticed. Your program then decides how to go on.
- No single operator goes from stored to live data. The
  [specification](docs/spec.md#from-stored-to-live-data) shows how to do it, and
  [this example](examples/stored_to_live.rs) is a complete program.
- Inside a `graph` some operators are missing, such as `map_async`, `join_as_of` and sorting. Use them
  before or after it.

## Roadmap

These are **not in the code yet**. There is no date for them.

- Several independent readers of one stream: `share`
- Joining records that are close in time: `join_within`
- Fewer records when there are too many: `debounce`, `throttle` and `sample`
- The other operators of the specification
- A first release on crates.io, with a guide

Python bindings, and saving the state of a pipeline, may follow if there is a need for them.

## Learn more and take part

- The [specification](docs/spec.md) explains every operator and the reasons behind the design, including
  what is still planned.
- [CONTRIBUTING.md](CONTRIBUTING.md) describes how to suggest a change.
- Is there a pipeline that you find hard to write today?
  [Tell us about it](https://github.com/obecto/potok/issues).

The names of many operators come from [Streamz](https://streamz.readthedocs.io/) and
[ReactiveX](https://reactivex.io/). The bounded buffers follow
[TPL Dataflow](https://learn.microsoft.com/dotnet/standard/parallel-programming/dataflow-task-parallel-library),
and the stream interface is that of [`futures`](https://docs.rs/futures).

## License

[MIT](LICENSE)
