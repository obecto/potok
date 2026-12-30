# potok

**Reactive streams for Rust that slow down instead of losing data, and tell you which step is slow.**

*Potok* (поток) means "stream" in Bulgarian and several other Slavic languages.

> [!NOTE]
> **potok is at the design stage. There is no code or crate to install yet.**
> The [specification](docs/spec.md) is open for comments, and this is the best time to shape it.
> The code on this page shows the planned API and will change.

## Why

Combining live streams is easy until one step falls behind. Then many tools either let a queue grow
until memory runs out, or drop records. And it is hard to see which step caused it.

potok is built around three promises:

- **No record is lost because of load.** Every buffer has a limit. When it is full, the step before it
  waits, all the way back to the source.
- **You can see the bottleneck.** potok names the step that is slow, or the input that has gone quiet.
- **Replays give the same result.** By default, inputs are merged by the time of the event, not by the
  moment it happened to arrive.

## What it will look like

```rust
let readings = merge((indoor, outdoor))   // two async streams, ordered by event time
    .map(parse)
    .buffer(1000)                         // absorbs bursts
    .map_async(enrich, 8)                 // up to 8 at a time
    .buffer(100)
    .accumulate(update_average);
```

New data wakes the pipeline up and flows forward through it. There is no polling interval and no
request for each record. On the outside, a potok stream is a regular
[`futures::Stream`](https://docs.rs/futures/latest/futures/stream/trait.Stream.html), so it works with
the async code you already have.

## Finding the slow step

When one step is slow, every buffer before it fills up. The step to look at is the one that reads from
the **last** full buffer:

```mermaid
flowchart LR
    S[source<br/>waiting] --> A["buffer<br/>1000 / 1000"]
    A --> B[parse<br/>waiting]
    B --> C["buffer<br/>100 / 100"]
    C --> D[enrich<br/>SLOW]
    D --> E["buffer<br/>3 / 100"]
    E --> F[your code]
```

potok works this out for you and reports it while the pipeline is running:

| When | What your program gets |
|---|---|
| At any time | The fill level and capacity of every buffer |
| A buffer reaches the level you chose | A warning. The stream goes on. |
| A buffer is full | A notice that sending has stopped, and which step is slow |
| There is room again | A notice of how long the wait was |
| A live input waits longer than you allow | A `BackpressureError` with all of the above |

potok slows down and reports. Your program decides what to do about it.

## Ways to combine streams

| | |
|---|---|
| **Merge**: every record comes out once | by event time *(default)*, by arrival, by priority, in turns, one after another |
| **Combine**: several inputs make one result | `zip`, `combine_latest`, `with_latest_from`, `zip_latest`, join as of a moment, join within a time window, switch to the newest stream |

The [specification](docs/spec.md#4-combining-streams) describes each of them.

## Where the ideas come from

- [Streamz](https://streamz.readthedocs.io/) (Python): the operator names and the way small graphs are written.
- [TPL Dataflow](https://learn.microsoft.com/dotnet/standard/parallel-programming/dataflow-task-parallel-library)
  (.NET): steps with bounded buffers, where sending waits for room.
- [`futures`](https://docs.rs/futures) (Rust): the stream interface that potok builds on.

If you want the ReactiveX model in Rust, look at [rxRust](https://github.com/rxRust/rxRust). As of
December 2026 it [lists backpressure operators as not implemented yet](https://github.com/rxRust/rxRust/blob/master/missing_features.md),
and backpressure is the main reason potok exists.

## Roadmap

- [x] First version of the specification
- [ ] Bounded buffers, the monitor and the core operators: `map`, `filter`, `accumulate`, `flatten`,
      `union`, `combine_latest`, `sink`
- [ ] Merge by event time, with completeness signals and sorting
- [ ] `map_async`, windows, sharing one stream between several readers
- [ ] The other ways to merge and combine
- [ ] Saving and restoring state
- [ ] First release on crates.io

Python bindings may follow if there is a need for them.

## Get involved

Comments on the design are very welcome. Good places to start are the
[design decisions](docs/spec.md#10-design-decisions) and [CONTRIBUTING.md](CONTRIBUTING.md). If you have
a pipeline that is hard to build with today's tools,
[tell us about it](https://github.com/todorkolev/potok/issues).

## License

[MIT](LICENSE)
