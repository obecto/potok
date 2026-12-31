# potok specification

**Draft 29 · 31 December 2026**

potok is a Rust library for describing and running pipelines over asynchronous streams. This document
says what it offers and how it behaves. Names and signatures are working ones until the first release.

1. [Overview](#1-overview)
2. [Streams and pipelines](#2-streams-and-pipelines)
3. [Operators](#3-operators)
4. [Combining streams](#4-combining-streams)
5. [Time](#5-time)
6. [State](#6-state)
7. [Flow control](#7-flow-control)
8. [Errors and endings](#8-errors-and-endings)
9. [Acceptance checks](#9-acceptance-checks)
10. [Design decisions](#10-design-decisions)

## 1. Overview

A **stream** is a series of records that arrive over time. A **pipeline** takes one or more streams,
applies operators to them and produces a new stream. That stream can be read by a program or used as
the input of another pipeline.

potok is built on these ideas:

- **Small parts that combine.** Each operator does one thing. The result of any operator is a stream, so
  operators can be put together freely.
- **The same pipeline for live and stored data.** Results depend on the records and their times, not on
  how fast they arrive.
- **Ordinary async Rust.** Inputs and outputs are `futures::Stream`s. Anything that is missing can be
  written as an async function that reads and sends records.
- **Predictable resources.** Memory is bounded, and a slow step slows its source down.

potok works in memory, inside one program. It does not store data, schedule work across machines or
connect to specific systems. The first version is for Rust only.

## 2. Streams and pipelines

### Writing a pipeline

Any `futures::Stream` becomes the input of a pipeline with `pipeline()`, or with `keyed` if its records
have a time ([section 5](#5-time)). Simple pipelines are written by chaining methods:

```rust
let warm = readings
    .pipeline()
    .map(|r| r.celsius)
    .filter(|c| *c > 25.0);
```

For branches, `graph` gives a handle to the input. The handle has the synchronous operators and can be
used more than once:

```rust
let range = readings.graph(|r| {
    let low = r.map(|x| x.min);
    let high = r.map(|x| x.max);
    low.combine_latest(high).map(|(low, high)| high - low)
});
```

In the other examples `readings` is already a pipeline. The records in a graph must be `Clone`. Handing
a record to the steps makes a copy only for the second and later uses of a handle. A step that remembers
records, such as `combine_latest`, makes its own copies as well.

A part of a graph that is needed more than once is an ordinary function. It names the type of the key and of
the records. With `K: Key` it works for every pipeline, with or without a time:

```rust
fn highest<K: Key>(level: Handle<'_, K, u32>) -> Handle<'_, K, u32> {
    level.accumulate(0, |top, level| *top = level.max(*top))
}

let both = readings.graph(|r| {
    let indoors = highest(r.map(|x| x.indoors));
    let outdoors = highest(r.map(|x| x.outdoors));
    indoors.combine_latest(outdoors)
});
```

A function with steps that need a time, such as `window`, asks for `K: Time`:

```rust
fn total<K: Time>(rain: Handle<'_, K, u32>, length: K::Distance) -> Handle<'_, K, u32> {
    rain.window(length).accumulate(0, |sum, mm| *sum += mm).map(|w| w.value)
}

let totals = rain.graph(|r| total(r, MINUTE).combine_latest(total(r, 5 * MINUTE)));
```

A stream can also be written as an async function that reads any number of inputs. Inside, it can
combine them, call other services or run a graph. This is the general form, and it is always available:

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

The function may use `?` on any error. An error ends the stream, as described in
[section 8](#8-errors-and-endings).

- **The function runs only while the stream is read.** `send` hands over one record and returns when the
  reader has taken it and asks for the next one. At most one record waits. `buffer(n)` adds room.
- **The stream ends when the function returns.** The function only borrows `out`, so it cannot keep it,
  give it to a task that goes on after the end or exchange it with the `out` of another stream. The
  compiler refuses such a program. `send` therefore has no error to report. A helper function that takes
  `out` writes its type as `&mut Out<'_, T>`.
- **A record is handed over when `send` is polled and finds room.** From then on it goes out, even if the
  function stops waiting, for example because it waits for several things and another one was ready first.
  The next `send` waits for room. If the function stops waiting before there was room, the record is
  dropped together with the call.
- **A panic in the function is the exception.** A record that was handed over in the same step is lost.

### Running a pipeline

- **Data drives the work.** A new record wakes the pipeline and moves forward through it. Nothing checks
  for updates on a timer.
- **A pipeline starts when it is read** and stops when it is dropped. The only exception is `live_buffer`, which
  starts when it is built, together with the steps before it ([section 7](#live-inputs)).
- **Reading gives `Result`s.** Each item is a record or the error that ended the stream, so an error
  cannot be mistaken for a normal end. The usual loop is `while let Some(x) = stream.try_next().await?`.
- **Neighboring synchronous steps run as one.** A record passes through all of them before the next one
  starts.
- **A pipeline gives way.** After a limited amount of work it returns control to the runtime, even if its
  input always has a record ready. This holds when nothing comes out, and also when every record comes out
  and the program reads them in a loop of its own. Other tasks can run, inputs that are combined by
  arrival get their turn, and a dropped pipeline can stop.
- **Branches of a graph stay together.** When they meet again, the result never combines the new value of
  one branch with the old value of another for the same record.

### Runtime

The core uses only the `futures` interfaces and does not depend on a particular async runtime. Work that
must go on while the reader is busy, such as filling a buffer or running steps in parallel, runs as
separate tasks. potok starts them through a small `Runtime` trait with three abilities: start a task, sleep
and tell the time for measuring how long something waits. An adapter for Tokio comes as an optional feature.

Whatever needs a runtime has two forms. The short one, such as `buffer(n)` or `retry`, uses Tokio and comes
with that feature. The one that ends in `_on`, such as `buffer_on(n, runtime)` or `retry_on`, takes the
runtime as its last argument and works with any.

## 3. Operators

Operators marked with ● form the core.

### Transform

| Operator | What it does |
|---|---|
| `map` ● | Changes each record. |
| `try_map` ● | The same, with a function that can fail. |
| `filter` ● | Keeps the records that match. |
| `filter_map` | Changes and filters in one step. |
| `flatten` ● | Turns records that hold several items into separate records. |
| `accumulate` ● | Keeps a state, updates it with each record and sends the new value. |
| `map_async(f, n)` | Runs an async function, up to `n` at a time. The output keeps the input order. |
| `try_map_async(f, n)` | The same, with a function that can fail. |

The calls of `map_async` run in the task that reads the pipeline, so they go on only while it is read. A
`buffer` after the step keeps them going while the reader is busy.

Calls start in the order of the records, and the results come out in that order too. A finished result that
waits for an earlier one still counts as one of the `n`, so a single slow call can hold back the start of new
ones. A result does not wait for more input: it comes out once it and all before it are finished. A
`CompleteTo`, an error of the input and its end keep their place behind the records before them. Up to `n`
signals can wait there as well, in addition to the records. All of them go on, so the results do not depend on
how long the calls take. When `n` signals wait, the step reads on only after some of them have gone on, so
many signals between two records can also hold back new calls.

A call that is still running when the stream ends early or is dropped is dropped too. This happens after an
error, or when a later step such as `take` needs no more. What such a call has already done, for example a
write to a database, stays done. potok does not run the call any further, but work that it has already handed
to another task or service may still finish. A call may also have finished for a record whose result never
comes out.

### Select

| Operator | What it does |
|---|---|
| `take`, `skip` | The first records, or all after them. |
| `take_while`, `skip_while` | The same, by condition. |
| `take_until` | Records until another stream sends something. |
| `changes` | Leaves out a record that is equal to the previous one. |
| `unique(n)` | Leaves out a record that is equal to one of the last `n` different records of the input. |

`changes` compares only the records, not their keys. The first record always goes on. A window is a record
with its start and end, so take its value with `map(|w| w.value)` first if only the value matters. After
`group_by`, each group is compared on its own, and a group that ended by `idle` starts anew.

`unique` also counts the records that it leaves out. With `unique(2)`, the input `a b a c a` gives `a b c`,
because the last two different records before the final `a` are `a` and `c`.

The first record of the other stream ends `take_until`. A `CompleteTo` does not. If the other stream ends
without a record, the main one goes on to its own end. If it fails, the result ends with that error. If both
have something ready, the other stream goes first. The result depends on the order of arrival, so it can differ
between runs.

A branch of a graph cannot end alone, so `take`, `take_while` and `take_until` are not available there.

### Group and summarize

| Operator | What it does |
|---|---|
| `chunks(n)` | Groups of `n` records. The last one can be smaller. |
| `sliding(n)` | The last `n` records, each time a new one comes. The first result comes with record `n`. |
| `window(length)` | Groups by equal periods of time. |
| `window(length).every(step)` | Periods that overlap. |
| `window(length).with_empty()` | Also gives the periods without records. |
| `session(gap)` | A group ends when nothing has come for `gap`. |
| `group_by(group, n)` | The next step keeps separate state for each group, for up to `n` groups. |

`window` and `session` say what a period is. The next call says what to keep of it:

```rust
let averages = readings
    .window(Duration::from_secs(60))
    .records(1_000)
    .map(|w| average(&w.value));

let totals = payments
    .window(Duration::from_secs(60))
    .accumulate(0, |total, p| *total += p.amount);
```

- **`records(capacity)` keeps the records**, up to the capacity in each period. One more is an error, because
  waiting would never free any room. **`accumulate` keeps only a running value** and needs no capacity.
- **The result is a `Window`** with its `start`, its `end`, the `value` and `is_complete`. With `every` there
  can be several, and they come out in the order of their ends. potok cannot know whether something came before
  the first record.
- **A window is complete if the input came to its end** ([section 5](#how-far-the-input-came)). Windows that the
  end of the input cut short are not complete. They still have their end as their key, although that time never
  came. Such a key does not show that the input came that far. On its own, it neither makes another window
  complete nor brings empty windows.
- **A window includes its start but not its end.** A record exactly on the border belongs to the later one.
  Windows start at multiples of the length, or of the step with `every`, counted from the zero of the time
  type. For `SystemTime` that is the Unix epoch. The step cannot be longer than the length, because records
  between two windows would then disappear. Building such a pipeline panics.
- **Windows that would start before the smallest time of the type do not exist.** With unsigned times, the first
  one of `window(60).every(10)` is therefore from 0 to 60. A record that would then be in no window at all is an
  error, and so is a record in a window whose end does not fit in the type.
- **With `every`, a record can be in several windows**, so records must be `Clone`.
- **A window comes out with the first record at or after its end**, or with a `CompleteTo` for its end or later. A
  signal for an earlier time is not enough, because potok does not know whether another time lies between.
  A session comes out in the same way.
- **A period without records gives no window**, unless the program asks for it with `with_empty()`. Its value is
  then an empty list, or the start value of `accumulate`. These windows begin after the first record and come one
  by one, each when its time is complete. A period that is not over when the input ends gives no empty window. A
  gap of any length therefore takes no memory, but a wrong time far ahead gives a window for every period up to
  it. With `group_by`, each group gets its own, until it ends. With `idle(d)`, the last empty one ends at most `d`
  after the last record of the group. To repeat the last known value instead, keep it in an `accumulate` after the
  window.
- **A session ends `gap` after its last record.** A record that comes exactly then starts a new one.
- **A chunk has the key of its last record.** A `CompleteTo` that comes while a chunk is filling waits for the
  next record, because the chunk may not come after its time was declared complete. Once a later record is in the
  chunk, the signal goes on. If the input ends first, the chunk comes out before the signal. If an error comes
  first, the signal is not sent, because the records of the unfinished chunk are missing.

`group_by` works with `accumulate`, `changes`, `chunks`, `sliding`, `window` and `session`. The result is the
group together with the value, and the grouping ends after that one step. More than `n` active groups are an
error. With `idle(d)`, a group ends when it has had no record for `d` in the time of the data, and starts anew
if it comes back.

The results of the groups come out in this order, even if their times are equal:

- **Results whose time has come**, such as windows and the chunks of idle groups, come out before the record or
  signal that shows it goes on.
- **A result that a record gives at once**, such as a full chunk, follows the order of the input.
- **What the groups still hold when the input ends** comes after everything else.

If several results of the first or of the last kind have the same time, the group that started first comes first.
A group that ended and comes back starts again.

What a group still holds must not go back in time compared with the other groups:

- **A chunk of a group that ends by `idle`** has the time of that end as its key, which is `d` after the last
  record of the group. This also holds when the input ends, if it came to that time
  ([section 5](#how-far-the-input-came)).
- **The other chunks that are still filling when the input ends** have the key of the last record of all groups,
  or of the last result if that is later. A `CompleteTo` waits for the next record of any group.
- **A window or a session always comes at its own end.** A group that is idle ends after its last one. Without
  `with_empty`, it does so even if the program sets no `idle`.

### Pace

| Operator | What it does |
|---|---|
| `delay(d)` | Adds `d` to the key of each record and signal. It does not wait. |
| `debounce(d)` | A record goes on once nothing newer has come for `d`. |
| `throttle(d)` | At most one record per period. |
| `sample(d)` | The latest record at the end of each period. A period without records gives nothing. |

These also use the time in the data. The last three leave records out because that is what they are for.

A result has the time at which it becomes certain as its key. For `debounce` this is the time of the record
plus `d`, and for `sample` the end of the period. `throttle` lets the first record of a period through with
its own key. The next period starts with the first record that is at least `d` later.

### Connect

| Operator | What it does |
|---|---|
| `buffer(n)` ● | Room for `n` records between two steps. |
| `live_buffer(n, max_wait)` | A buffer for an input that does not wait. It collects from the moment it is built, and ends with an error if a record waits longer than `max_wait` for room ([section 7](#live-inputs)). |
| `share(n)` | Several independent readers of one stream, each with a buffer of `n`. A reader that joins later sees the records from then on. One that is dropped no longer holds up the others. |
| `sink` ● | Runs the pipeline and gives each result to a function. |

## 4. Combining streams

### Merge

Records of the same type from several streams become one stream. Every record comes out once.

| Operator | Order of the output |
|---|---|
| `merge` ● | By the time of the records. For equal times, by the order in which the inputs are listed. |
| `union` ● | By arrival. Inputs that have records ready take turns. The order can differ between runs. |
| `merge_by_priority` | Whatever is ready on the input with the higher priority goes first. |
| `concat` | All of the first input, then the second, which is not read before that. |

`merge` is the recommended default, because its result can be repeated.

`concat` cannot know whether something is missing between its two inputs. The program has to make sure that the
first one is complete up to where the second one begins. [Section 7](#from-stored-to-live-data) shows this for
stored and live data.

`merge` and `union` have two forms. The method joins two streams: `a.merge(b)`. The function takes a list of
any length: `merge(inputs)`. An empty list gives a stream that ends at once, without an error.

For `merge`, a list gives the same records in the same order as `a.merge(b).merge(c)`. For `union`, it gives
the same records, but the order can differ from `a.union(b).union(c)`, because both work by arrival.

The streams in a list must have the same Rust type. `boxed()` gives differently built pipelines one common
type, `Boxed`, at the price of an indirect call for each record.

### Combine

Records from several streams become one result.

| Operator | Result |
|---|---|
| `zip` | First with first, second with second. It ends with the shorter input, and the rest of the other is not read. |
| `combine_latest` ● | The latest value of every input, each time one of them has a new one. |
| `with_latest_from` ● | Each record of the main input with the latest of the others. Main records that come before the others have a value are skipped. |
| `zip_latest` | The same, but those early main records wait instead of being skipped. |
| `join_as_of` | Each record of the main input with the latest one of the other up to the same time. Main records that come before the first other one are skipped. |
| `join_within(d, capacity)` | The pairs whose times are at most `d` apart. |
| `switch` | The records of the newest inner stream. When a new one arrives, the old one ends. |

`merge`, `join_as_of` and `join_within` work on the time of the records, so their result does not depend
on which input is faster. The others respond to the order of arrival, except `zip` and `concat`, which
depend only on the order inside each input.

`join_as_of` uses the last of several other records with the same time. It therefore gives a result only when
that time is complete ([section 5](#5-time)), so a quiet other input holds the main one back. To use only records
from before that time, give the other input a key that is later by the smallest step of its time type.

Only a record of the main input waits for the other one. The signals, the end and an error of the main input
come through in their place. An error of the other input comes out when a main record needs a value from that
time or later. If it has no time, its place is right after the last record or signal of that input. If the other
input ends without a record, the stream ends at the first main record whose time that input had not declared
complete. Main records before it are skipped. So the result never depends on which input is faster. If the main
input is quiet, whoever [watches](#watching-a-pipeline) the pipeline still learns of the failure at once.

`join_within` reads the input that is behind in time, so it holds only records that can still find a pair.
If one input has more of them than the capacity, that is an error, because waiting would never free any room.

`combine_latest` and `with_latest_from` together cover every choice of inputs that lead to a result. For
example, `a.combine_latest(b).with_latest_from(c)` gives a result for each new `a` or `b`, but not for `c`.

When an input of these two ends, its latest value stays in use. If it ends without ever having sent a
value, no result is possible any more. The combined stream then ends and stops its other input. Whatever
that input would still have sent, including a signal or an error, is not read.

`union`, `combine_latest` and `with_latest_from` take what is ready when they look. An input can have
nothing ready although more is coming: its source may be slow, or a step before it may be giving way
([section 2](#running-a-pipeline)). The operator then goes on with the other input and the latest value it
has. So the way stored data is read can change which values meet, and one input may fall further and further
behind the other. When a pause comes is not part of the contract. Where values have to match in time, use
`join_as_of`.

### Inside a graph

`combine_latest` and `with_latest_from` also bring the branches of a graph together. All branches handle a
record before they meet. If a branch leaves the record out, for example with `filter`, its latest value is
the one from an earlier record.

Branches can meet if they went through the same `flatten` steps since their last window. Otherwise one has
several records where the other has one, and nothing says which belong together. Building such a graph panics
with an explanation that points to the place in the program.

**A graph handles one time after the other.** A record goes through all branches at its own time. When a
window or a session ends, the graph has a pass of its own for that end, before the record or signal that shows
it. In this pass only what ended is new. The other branches have no new record, as with `filter`.

Windows that end at the same time come in the same pass, so `combine_latest` gives one result for them. If
only one of them ends, it is combined with the newest finished window of the other. There is no result before
each has finished one.

The results are the same as in a chain of the same steps, except in the two cases at the end of this section.
They can come out earlier, because a graph knows the time of every record at once, even if a branch leaves the
record out. So if the input fails, a graph may have given more finished windows before the error. It may also
have given fewer, if a chunk in another branch held back a signal.

Steps that give records another place in time or read another stream are not available: `sort_by_time`,
`join_as_of`, `join_within` and the steps under [Pace](#pace). `group_by` has no `idle`, `chunks`, `window` or
`session` there. Groups that need them come before the graph. `map_async` and `try_map_async` are not
available there either, because a graph finishes one record before it takes the next. They come before or
after the graph.

**When the input ends**, the windows that are still open end in the order of their ends, in all branches
together. A chunk that is still filling goes on as soon as nothing before it can add to it any more: at once,
if there is no window before it, and otherwise after the last window that can. For example, `window(10)`,
`chunks(2)` and `window(60)` get the records 5, 15 and 25. The windows that end at 10 and 20 fill a chunk. The
one that ends at 30 goes on alone right after its end, so the window that ends at 60 has both chunks.

**A `CompleteTo` that comes while any chunk in the graph is filling** waits for the next record that the graph
receives. Until then, windows still end up to its time, in all branches together, but only as long as every
chunk that is filling can still get something from a window before it. Otherwise, that chunk would come too
late if the input ended now. If the input ends first, the chunks that nothing can add to any more go on first,
even if the signal is for an earlier time. Then come the windows that end up to the time of the signal, with
the results that follow from them, then the signal, and then the later windows. If an error comes first, the
signal is not sent.

**The last chunk can have a later key than in a chain.** A chunk that was still filling when the input ended
has the key of the last record that the graph received, or of the last window that ended if that is later. In
a chain, it has the key of the last record in it. The two differ if a step before the chunk, such as `filter`,
left out what came after that record. The chunk can then also belong to a later window.

**After a `concat`, a window can be marked as not complete although a chain has it as complete.** If an
earlier input of the `concat` ended in the middle of a window or session, its result has a key that this input
did not reach. When a graph receives such a record, it first ends all windows up to that key, because another
branch may give a result for it at once. Those that end after the point to which the input had come
([section 5](#how-far-the-input-came)) are marked as not complete, and `with_empty` adds no empty ones among
them. The windows that end up to that point are the same as in a chain. In a chain, a step before the window
can leave the record out or keep it for later. The window then ends with a later record, which can show that
the input did come that far. The windows that both give hold the same records. Steps after them, such as
`chunks`, work with the windows they get, so an empty one that is missing changes their results too.

## 5. Time

**potok never uses the computer's clock to decide a result.** The time comes from the records.

### Keys

`keyed` names the time of a record:

```rust
let readings = sensor.keyed(|r| r.time);
```

The key stays with the record through the following steps, so `map` changes only the value. A window has
the time of its end as its key. Operators that need time accept only keyed streams.

Operators that calculate with time, such as `window` and `delay`, also need a key that implements `Time`: it can
be moved by a distance in both directions and knows where a period starts. potok implements it for integers, with
integer distances, and for `SystemTime`, with `Duration`. A program can implement it for its own types. A time
that does not fit in the type is an error and never wraps around. If potok only needs it for a comparison, it is
later than every other time instead. `sort_by_time` then holds the record until the end. A distance can also be
finer than the type can hold, for example one nanosecond where the clock counts in steps of 100. Where a new time
is calculated from it, such as the end of a window, that is an error. `sort_by_time`, `sort_events` and
`join_within` only compare existing times, so they may cut such a distance. The record order, the late records
and the pairs stay the same. A sorted record can only come out a little earlier.

Any type can be a key if it can be ordered, cloned and printed, and is `Send`, `Sync` and `'static`. An error
carries the key of the record that failed, and errors must be able to move between threads and be shared.

When streams are combined, the result has a key only if its order is the order of time:

- `merge` keeps the key of each record. `join_as_of` keeps the key of the main input, and a pair from
  `join_within` has the later of its two times.
- `with_latest_from` and `zip_latest` keep the key of the main input.
- `concat` keeps the keys and the signals. The second input must go on where the first one stopped. A record
  that goes back in time there is an error like any other. A signal from the second input is left out only if
  its key is at or below the first input's latest `CompleteTo`, or below the first input's last record key.
- `union` and `combine_latest` follow the order of arrival, and `zip` pairs records of different times, so their
  result has no key. `keyed` can name one again if the records are in order.

### When a time is complete

A window can close, and a merge can go on, only when no earlier record can come. Three things prove that:

- **The next record.** A record with key `t` shows that everything before `t` has arrived. More records
  with key `t` may still follow.
- **`CompleteTo(t)`.** A signal that no more records with a key up to and including `t` will come. It
  travels in the stream together with the records, so it cannot overtake them. Operators pass it on. If several
  have to wait for the next record, as with `chunks`, only the one with the latest time goes on, because it
  covers the others. An input sends it through `from_events`, and `into_events` lets a program read it. In a
  `merge`, a signal takes its place by time like a record, so it does not depend on which input is faster either.
- **The end of the input.**

A quiet input holds back the operators that depend on it. An input that can be quiet for long should
therefore send `CompleteTo` now and then.

### How far the input came

When a stream ends, some windows, sessions and groups with `idle` are still open. They are complete if the input
came to their end, with a record or a signal for that time or later. A record counts here even if a step on the
way has left it out, for example `filter`.

- **The input begins where its time is set**: at `keyed`, `sort_by_time` or `from_events`. What a step before
  that has left out is not known.
- **If a step ends the stream early**, such as `take`, only the records and signals that reached this step
  count. For `take_while`, this includes the record at which it stops. What a `buffer` or `map_async` has read
  ahead does not count, and neither does what an earlier step has left out since. Otherwise the result could
  depend on speed.
- **When streams are combined**, `merge` and `join_within` count the input that came furthest. `join_as_of`,
  `with_latest_from` and `zip_latest` count the main input. `concat` counts the second input. What the first one
  has given counts as well, because the second one cannot go back behind it. What was left out of the first one
  counts only if the second ended without any record or signal, also none that was left out.

### Order

A keyed input must be ordered. A record with a key below the previous one, or at or below the last
`CompleteTo`, is an error that names the input and both keys. An input without a name (`named`) is shown by
the place in the program where its key was set, and an input from a list also by its position there
([section 8](#8-errors-and-endings)).

An input that is slightly out of order uses `sort_by_time(key, distance, capacity)` instead of `keyed`. It holds
records until a key that is `distance` later has arrived, then sends them on in order. Records with equal
keys stay in the order in which they came. A record that is late by exactly the distance is still in time.

- **A record that is later than that is an error**, unless the program says what to do with it. The function in
  `sort_by_time(..).on_late(|record| ..)` receives such records, and the stream goes on.
- **More held records than the capacity are an error too**, because waiting would never free any room.
- **Before any error, the held records are sent on in order.** This is the same when the input itself fails.
- **`CompleteTo` from before the step does not pass it**, as with `keyed`, because it is about another key. If the
  input is quiet, the last records therefore wait for the next one or for the end.

An input that is out of order but knows when a time is complete gives `Event`s as its records and uses
`sort_events(distance, capacity)`. Their keys may be out of order. A `CompleteTo(t)` among them sends on
everything held up to `t` and then goes on itself, so a quiet input does not hold back anything up to `t`. A
record at or below an earlier `CompleteTo` is late too, even if it is within the distance. `on_late` receives it
like any other late record. Without `on_late` it is an error that names the record and the signal.

## 6. State

A pipeline keeps its state in memory: running values, open windows and records that wait for others. When the
program stops, this state is gone.

A program that starts again reads its stored input from an earlier point and leaves out the results it already
has. For windows, joins and `sliding` it is enough to go back as far as they look. A value that `accumulate` has
kept since the beginning can be stored by the program and given as the start value.

Saving and restoring the state of a whole pipeline may come later as an optional addition. It does not shape
the rest of the library: no operator is limited or left out because of it, records need no `serde`, and a
program that does not use it does not pay for it.

## 7. Flow control

Steps, inputs and readers work at different speeds. These rules keep a pipeline stable.

### Backpressure

1. Every buffer has a capacity, including those inside operators such as `zip`.
2. When a buffer is full, sending waits. The wait reaches back to the source.
3. No record is dropped because of load. Only `live_buffer` can end its input for this reason, and always with an
   error ([live inputs](#live-inputs)).
4. When a stream is shared, the slowest reader sets the pace.

potok itself works inside one program. An adapter that takes a stream to another process should keep the same
rules: the reader grants room for a number of records in advance, so the sender does not wait for a reply
to each one.

If readers of one `share` meet again in the same pipeline, one buffer can fill up while the join waits for
another reader. potok detects such a pipeline that can no longer continue and ends it with an error that names
the readers.

### Watching a pipeline

`watch()` gives a handle that can be used from another task while the pipeline runs. At any moment it shows the
capacity and fill level of every buffer, how long sending has been blocked and the key of the last processed
record. A record counts as processed when the next one is asked for. A step such as `chunks` or `map_async`
can still hold it then. Steps are listed from the inputs to the output, with their operator and their place in
the program. potok also names what the others are waiting for:

- **a slow step**: the one that reads from the last full buffer on the way to the output
- **a slow reader**, if the output itself is full
- **a quiet input** that a merge or a join needs
- **a failed input** whose error waits for its place in a merge

The program can ask for notices when a buffer reaches a chosen level, when it is full, when there is room
again and when an input fails. They travel on a separate path and do not wait behind the data. If the program
does not read them, potok keeps the newest state of each buffer with the highest level since the last look, and
every failure. Memory stays bounded this way.

A pipeline that is read inside a function of `stream`, or that passes through `into_events` and other code, is not
visible from outside. The program watches it separately.

### Live inputs

Reading stored data more slowly is harmless. A live source, however, does not slow down. `live_buffer(n, max_wait)`
gives such an input room for `n` records and says how long one may wait when there is no room. It collects from the
moment it is built, even if nobody reads yet.

The time counts from the moment a record waits because the buffer is full, until there is room for it. A full
buffer behind which nothing waits does no harm. A signal takes a place and waits like a record. The end of the
input and its own error may wait for any time, because nothing comes after them.

When a record has waited too long, reading the input stops with an error of the kind `WaitedTooLong`. It names the
`live_buffer` and the key of the record that found no room, which is where the gap begins. `watch()` shows the error
at once, while the buffers are still full. The stream itself first gives the records that were already accepted, and
then the error. The program decides whether to finish them, do less work, reconnect or stop. If the other side
closes the connection, the source reports an interruption, so the gap is visible.

### From stored to live data

A program often begins with stored records and goes on with live ones. It opens the live input first, so that
nothing is lost while it reads the stored part:

```rust
// The live input has every record after `live_from`.
let (live, live_from) = open_live().await?;
let live = live.keyed(|r| r.time).live_buffer(10_000, Duration::from_secs(5));

// The storage has every record up to and including `complete_to`.
let (stored, complete_to) = storage.read().await?;
if complete_to < live_from {
    return Err("records are missing between the stored and the live part".into());
}

let stored = stored.keyed(|r| r.time);
let all = stored.concat(live.skip_while(move |r| r.time <= complete_to));
```

Everything up to `complete_to` comes from the storage, and everything after it from the live input. Nothing is
compared by content, so different records with the same time all stay.

- **Both times are times of the records.** The program's own clock cannot replace them. If a live source gives its
  records in order but does not say where it begins, the time of its first record can be `live_from`.
- **A record must have the same time in both places.** Otherwise it can be missing or come twice.
- **If the storage is behind**, the program can read it again a little later. The live input goes on collecting.
- **The buffer has to hold what arrives while the stored part is read.** For a long history, the program first reads
  the old part and opens the live input only for the rest.
- **If the live source can begin at a given record**, none of this is needed: `stored.concat(live)` is enough.

### The clock

The computer's clock measures waiting and nothing else: this limit, how long sending has been blocked, and
the pauses of `retry`. It can end a live input with the error above. Apart from that, it never decides which
records come out, and it never changes what they contain. It comes from the `Runtime`, so a test can control
it.

## 8. Errors and endings

- **An error ends the stream by default.** The results before it are delivered first. The error names the
  step and, for keyed streams, the record's key. If the program gave the input a name with `named`, the
  error has that too. An error can be cloned, because every reader of a shared stream gets it.
- **An error from a list of inputs has the position of its input**, counted from 0. This holds for every error
  that comes through that input. If lists are nested, it is the position in the outermost one, because
  that is the list the reader knows. The name from `named` is the one closest to the source. Together they
  show both ends of the way.
- **In a `merge`, an error has its place in time.** The records of the other inputs that come before it are
  delivered first, so the result can be repeated. If another input is quiet, this can take a while. A
  program that watches the pipeline ([section 7](#watching-a-pipeline)) is told about the failure at once.
- **An input that fails before its first record or signal** may have no key to give its error a place. The
  `merge` then reports the error at once, without waiting for the other inputs. If several inputs fail in
  this way, the error that arrives first is reported. This is the only result of a `merge` that can depend
  on speed, and no record has been delivered before it.
- **Handling is explicit.** `on_error` follows a step whose function can fail, such as `try_map`:
  `try_map(f).on_error(g)`. The function `g` gets the error, with the key of the record, and decides: replace the
  result, skip the record or stop with an error. The stream then goes on with the next record. It handles only the
  errors of that step, also inside a graph. The failed record itself has moved into the step. If `g` needs it,
  the step can put it into its error.
- **A failed call of `try_map_async` waits for its place.** The results before it come out first, and
  `on_error` gets the errors in the order of the records. With `on_error`, new calls go on starting in the
  meantime. Without it, none starts after a failure. If the error ends the stream, the calls for later records
  are dropped, even if they have already started.
- **An error that ended an input is final.** An input that can go on after a failure gives `Result`s as its records.
  `try_map(|r| r).on_error(g)` then handles them.
- **`retry` repeats an async call** with a limit and a pause that the program chooses. It is a function around
  the call, so it works in `try_map_async` and in a function of `stream` alike:

  ```rust
  let customers = orders.try_map_async(
      |order| {
          retry(
              5,
              move || find_customer(order.clone()),
              |error, failed| error.is_busy().then(|| SECOND * failed),
          )
      },
      8,
  );
  ```

  The limit counts all calls, also the first. After a failure, the last function gets the error and the number
  of calls that have failed so far. It gives the pause before the next call, or `None` to stop at once. A
  constant pause is `|_, _| Some(SECOND)`. After the last call there is no pause, and its error is the result.
  `on_error` therefore sees only that one. A call that is repeated may run its effects more than once. While
  it pauses, it keeps its place among the `n` of `try_map_async`.
- **When an input ends**, operators send what they still hold, such as the last window, and then end too. Windows
  that the end of the input cut short are marked as not complete.
- **When an error ends the stream**, unfinished windows, sessions and chunks are not sent, because they would look
  like results. `sort_by_time` still sends the records it holds, because each of them is whole.
- **When a stream is dropped**, the tasks that potok started for it stop, and so do the calls of `map_async`
  and `try_map_async`.

## 9. Acceptance checks

An operator is finished when it passes the checks that apply to it.

| Check | What it proves |
|---|---|
| Example from the documentation | It compiles, runs and gives the result that is shown. |
| Live and replay | The same records with different delays give the same result for every operator that works by time. |
| Branches in a graph | No mixed values. |
| The same steps in a chain and in a graph | They give the same records with the same keys, also beside other branches. The only differences are those that [Inside a graph](#inside-a-graph) describes. |
| A record that goes back in time | The error names the input and both keys. |
| Records that are left out before a window | They still show how far the input came. The same windows are complete as if the records had stayed. In a chain, there is one exception, which follows from the last paragraph of [Inside a graph](#inside-a-graph). |
| A failing step | Earlier results arrive, and the error names the step. With `on_error`, the stream goes on with the next record. |
| Async calls that finish in another order | The results and errors come in the order of the records, with their keys. Signals stay behind the records before them, and all of them go on. The events are the same, however long the calls take, also if a later step fails. Never more than `n` records and `n` signals are inside the step, also when the first call is the slowest. |
| A stream that ends while calls are running | The calls are dropped, both after an error and after a drop. Without `on_error`, no call starts after a failure. |
| A call that fails and is repeated | The number of calls and the pauses are the chosen ones, with a test runtime. There is no pause after the last failure. Dropping the stream in a pause stops the repeating. |
| An input that always has a record ready | Other tasks still run, and a dropped pipeline stops, also when every record is filtered out and when the program reads in a loop of its own. |
| Ending and dropping | Held records are sent when the input ends. No task keeps running after a drop. |
| Fast source, slow reader | The number of waiting records stays within the capacities plus the records being processed. All arrive in order. |
| One slow step or quiet input | It is the one that is named, also in a graph with branches. |
| A live input over its limit | `watch()` shows the error while the buffers are still full. The stream gives the accepted records, then the error with the key of the record that found no room. |
| A live input within its limit | A full buffer behind which nothing waits, or only the end or an error of the input, does not lead to `WaitedTooLong`, however long it takes. |
| A live input that nobody reads yet | It collects from the moment it is built. If it is dropped before the first read, its task stops and the source is dropped. |
| From stored to live data | If the stored part reaches the live one, every record comes out once and in order, also if several have the time where they meet. The program of section 7 ends with its error if it does not. |
| Readers of one `share` that meet again | A pipeline that cannot continue ends with an error. One whose reader is only slow does not. |
| Another runtime | The core builds without Tokio and passes the same checks with a test runtime. |

## 10. Design decisions

| Question | Decision | Why |
|---|---|---|
| Which stream interface? | `futures::Stream`. | It is what async Rust libraries already use. |
| How are branches written? | Chaining for lines, `graph` for branches, `share` for independent readers. | One set of operators, and it is clear which parts run together. |
| Which time does a graph use? | That of the current record, or of the window that ends. `Handle` names its type. | Windows of several lengths can work on one stream and meet again. |
| What does reading give? | `Result<T, Error>`. | A plain value would make an error look like the end of the stream. |
| How is it chosen which inputs lead to a result? | With `combine_latest` and `with_latest_from`. There is no separate setting. | Two known operators cover every choice. |
| Which async runtime? | None in the core. A small trait, with an adapter for Tokio. | potok fits into existing programs, and tests can control time. |
| Which order does `merge` use? | The time of the records. `union` merges by arrival. | The result can be repeated. |
| How does an input say that a time is complete? | With `CompleteTo(t)` inside the stream. | It keeps its place among the records. |
| What happens to a record that goes back in time? | It is an error. Sorting is a separate step with a limit. | Other operators can rely on the order, and no data disappears unnoticed. |
| Which errors can be handled? | Those of a function that failed for one record. | The steps before it are intact, so the stream can go on. |
| When does the error of an async call come out? | In the place of its record. | The result does not depend on which call finishes first. |
| How does a program go on after a restart? | It reads stored input again from an earlier point. | Operators that work by time give the same results again, and all of them can stay simple. |
| Does an empty period give a window? | Only if the program asks for it. | A long gap would otherwise bring many results that nobody expects. |
| What limits a window? | A capacity, or a running value instead of records. | A period of time says nothing about how much comes in it. |
| What happens when a buffer is full? | The sender waits. | Memory stays bounded and data is kept. |
| What if the source cannot wait? | `live_buffer` ends with an error after a time that the program chooses. | A visible gap is better than records that disappear or memory that grows without a limit. |

The first implementation has confirmed two of these decisions. The `graph` closure is convenient to write: the
handles can be copied, so branches need no clones or lifetimes. Steps without a buffer between them do
not pay for a task.

How much work makes a buffer worth it was measured for two steps that compute without waiting, with two worker
threads. When the step with less work took about 10 µs per record or more, a buffer with room for 16 or for 1000
records made the whole faster in every case. With less work it sometimes helped and sometimes cost more than it
brought, and that also depended on which of the two steps came first. Groups of 64 records, made with `chunks` and
followed by a small buffer, were usually faster, even with 0.1 µs per record in each step. A group waits until it is
full or the input ends, so this suits inputs with many records.

A `graph` with three windows, two `with_latest_from` and an `accumulate` took about 0.2 µs per record more than a
loop written by hand that reads the same input as a pipeline, on one thread. That was 18 % of the whole time with
1 µs of other work per record, and 7 % with 3 µs.

These numbers come from one processor, which was also doing other work. They show the order of magnitude and
promise nothing. `benches/step_cost.rs` repeats the measurement.
