<p align="center">
  <img src="docs/images/banner.svg" alt="potok: composable reactive streams for Rust" width="100%">
</p>

**potok is a Rust library for working with data that keeps arriving.** You describe how streams are
transformed, combined and summarized, and potok runs that description as the data comes in.

> [!NOTE]
> potok is being designed and built. There is no release yet, and the code on this page shows the
> planned API. The [specification](docs/spec.md) describes it in full.

## What is it for?

Many programs have to make sense of several things that happen at the same time: sensor readings,
messages, user actions, answers from other services. Each arrives at its own pace. The useful result
often depends on more than one of them, and on what came before.

Written by hand, this turns into tasks, channels, locks and timers. With potok it is a pipeline that
reads from top to bottom:

```rust
use potok::prelude::*;

// Two independent async streams. Each record knows when it was measured.
let temperature = temperature_sensor().keyed(|r| r.time);
let humidity = humidity_sensor().keyed(|r| r.time);

let mut comfort = temperature
    .join_as_of(humidity)                               // the humidity at that moment
    .map(|(t, h)| comfort_index(t.celsius, h.percent))
    .window(Duration::from_secs(60))                    // one-minute windows
    .records(1_000)                                     // of at most 1000 records
    .map(|window| average(&window.value));

while let Some(value) = comfort.try_next().await? {
    println!("comfort over the last minute: {value:.1}");
}
```

<p align="center">
  <img src="docs/images/pipeline.png" width="360" alt="The pipeline above, from top to bottom: temperature and humidity go into join_as_of, then map to the comfort index, a 60-second window, map to the average, and the result reaches your code.">
</p>

*Potok* (поток) is the word for "stream" in Bulgarian and several other Slavic languages.

## What you can do with it

| | |
|---|---|
| **Transform** | Change, filter, flatten and accumulate records, one at a time |
| **Combine** | Merge streams, pair them up, or join them by time |
| **Summarize** | Windows by count, by time or by activity, and separate state for each key |
| **Branch** | Split a stream, process the parts differently and bring them together again |
| **Call other services** | Run async work for many records at once and keep their order |
| **Replay** | Run the same pipeline over stored data and get the same result as live |
| **Continue** | Save the state of a pipeline and carry on from the same place |

## A few examples

**Look something up for every record**, up to eight at a time, with the results in the original order:

```rust
let orders = incoming
    .map_async(|order| find_customer(order), 8)
    .filter(|order| order.customer.is_active);
```

**Keep separate state for each key**, here a running total for each account:

```rust
let balances = payments
    .group_by(|p| p.account, 10_000)
    .accumulate(0, |total, p| *total += p.amount);
```

**Use the same input twice.** Both branches see each record together, so they always match:

```rust
let range = readings.graph(|r| {
    let low = r.map(|x| x.min);
    let high = r.map(|x| x.max);
    low.combine_latest(high).map(|(low, high)| high - low)
});
```

**Write your own stream** when ready-made operators are not enough. It is ordinary async Rust, and the
result is a stream like any other:

```rust
let alerts = stream(async move |out| {
    while let Some(reading) = readings.try_next().await? {
        let limit = limit_for(reading.room).await?;
        if reading.celsius > limit {
            out.send(Alert::new(reading, limit)).await;
        }
    }
    Ok(())
});
```

## How it works

**It is reactive.** New data wakes the pipeline up and moves forward through it. Nothing checks for
updates on a timer.

**It fits into async Rust.** Inputs and outputs are regular
[`futures::Stream`](https://docs.rs/futures/latest/futures/stream/trait.Stream.html)s, so potok works
with the libraries you already use. The core does not depend on a particular runtime. An adapter for
Tokio comes as an optional feature.

**Time comes from the data.** Windows and joins use the time in the records, not the time at which they
happened to arrive. This is what makes a replay give the same result.

**It handles different speeds.** Buffers have a limit you choose. If a step cannot keep up, the steps
before it wait, so memory stays bounded and no data is lost because of load. potok can also show how
full each buffer is and which step the others are waiting for.

## Where the ideas come from

- [Streamz](https://streamz.readthedocs.io/) for Python: small, readable graphs and the names of many operators.
- [ReactiveX](https://reactivex.io/): a rich, shared vocabulary for combining streams.
- [TPL Dataflow](https://learn.microsoft.com/dotnet/standard/parallel-programming/dataflow-task-parallel-library)
  for .NET: steps with bounded buffers.
- [`futures`](https://docs.rs/futures) for Rust: the stream interface that potok builds on.

## Roadmap

- [x] Specification
- [x] **Core:** transform operators, `graph`, buffers, custom streams, keyed streams, `merge` and `union`
- [ ] **Foundation:** watching a pipeline, handling errors, saving and restoring
- [ ] **Time:** joining by time, sorting, windows
- [ ] **Async and live:** `map_async`, joining stored and live data, limits for live inputs
- [ ] **The full set:** several readers of one stream, separate state for each key, and the remaining operators
- [ ] **First release** on crates.io, with a guide and runnable examples

Python bindings may follow if there is a need for them.

## Learn more and take part

- The [specification](docs/spec.md) explains every operator and the reasons behind the design.
- [CONTRIBUTING.md](CONTRIBUTING.md) describes how to suggest a change.
- Is there a pipeline you find hard to write today? [Tell us about it](https://github.com/obecto/potok/issues).

## License

[MIT](LICENSE)
