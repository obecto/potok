# potok specification

**Draft 1 · 30 December 2026**

This document describes how potok should behave. Nothing here is implemented yet. Names and signatures
in the examples are working ones.

1. [Scope](#1-scope)
2. [Execution](#2-execution)
3. [Operators](#3-operators)
4. [Combining streams](#4-combining-streams)
5. [Backpressure](#5-backpressure)
6. [Finding the bottleneck](#6-finding-the-bottleneck)
7. [Stored data and live inputs](#7-stored-data-and-live-inputs)
8. [State](#8-state)
9. [Acceptance checks](#9-acceptance-checks)
10. [Open questions](#10-open-questions)

## 1. Scope

potok is a general-purpose Rust library for combining asynchronous streams in memory. It provides
operators, bounded buffers, backpressure and a view of where a pipeline is slow.

It does not store data, schedule work across machines or connect to specific systems. Any
`futures::Stream` can be an input.

The first version is for Rust only.

## 2. Execution

- **Data drives the work.** A new record wakes the pipeline and moves forward through it. There is no
  polling interval and no separate request for each record.
- **The outside is standard.** A potok stream implements `futures::Stream`, and so do its inputs.
- **Synchronous steps run as one.** Between two buffers, a record passes through all synchronous steps
  before the next one starts. There are no hidden buffers between them.
- **No mixed values.** When a stream is split and the branches meet again inside such a group, the
  result never combines the new value of one branch with the old value of another for the same record.

A stream can also be written as an async generator that reads several inputs. Inside it can merge
them, do asynchronous work or run a small graph of operators.

## 3. Operators

| Group | Operators |
|---|---|
| Transform | `map`, `filter`, `flatten`, `accumulate`, `map_async` |
| Buffer | `buffer(n)` |
| Combine | See [section 4](#4-combining-streams) |
| Window | By number of records and by time |
| Share | One stream, several readers |
| Finish | `sink` |

`accumulate` keeps a state and updates it with each record. `map_async(f, n)` runs up to `n` calls at
the same time and keeps the order of its input.

**Time never comes from the computer's clock.** Windows and other timed operators use the time in the
data, or a time that the program supplies. The same input gives the same output, live or replayed. The
only exception is the limit on how long a live input may wait ([section 7](#7-stored-data-and-live-inputs)),
which measures real waiting.

## 4. Combining streams

All of the following are supported. **If the author does not choose, streams are merged by event time.**

### Merge

Every record of every input comes out once.

| Way | Order of the output |
|---|---|
| By event time *(default)* | By the time key of the records. Equal keys follow the order in which the inputs are listed. |
| By arrival | As records come in. The order can differ between runs. |
| By priority | Whatever is ready on the input with the higher priority goes first. |
| In turns | One record from each input that has one ready. |
| One after another | All of the first input, then the second. |

### Combine

Several inputs make one result.

| Way | Result |
|---|---|
| `zip` | First with first, second with second. |
| `combine_latest` | The latest value of every input, each time one of the chosen inputs (`emit_on`) has a new one. |
| `with_latest_from` | Each record of the main input with the latest of the others. Main records that come before the others have a value are skipped. |
| `zip_latest` | The same, but those early main records wait instead of being skipped. |
| Join as of a moment | Each record with the latest one of the other input up to the same event time. |
| Join within a window | The pairs whose event times are within a given distance. |
| Switch | The records of the current inner stream, until a new inner stream arrives. |

Some of these leave records out by definition: `with_latest_from` skips early records, and switching
ends the old inner stream. That is the author's choice and never depends on load.

### Waiting for event time

Merging and joining by event time have to wait until no earlier record can come. Two things prove that:

- the next record of the input
- a signal that **the input is complete up to a given time**

Without either of them, a quiet input holds the others back. potok then names the input it is waiting
for ([section 6](#6-finding-the-bottleneck)).

## 5. Backpressure

These rules hold for every connection:

1. Every buffer is in memory and has a capacity. There are no unbounded buffers, including inside
   operators such as `zip`.
2. When a buffer is full, sending waits. The wait reaches back to the source.
3. No record is dropped because of load.
4. When a stream is shared, the slowest reader sets the pace.
5. When a stream crosses a process or a network, the reader grants room for a number of records in
   advance. The sender does not wait for a reply to each one.

**Split and join.** If branches with their own buffers meet again, one branch can fill up while the
join waits for the other, and neither can continue. potok must detect this and report it as an error
that names the branches. It must never hang silently.

## 6. Finding the bottleneck

At any moment the program can read the state of every buffer: the name of the step, the capacity, the
number of waiting records, how long sending has been blocked and the key of the last processed record.

potok also names the cause:

- **A slow step.** It is the one that reads from the last full buffer on the way to the output.
- **A slow reader.** If the output itself is full, the program that reads it is the slow part.
- **A quiet input.** A merge or a join is waiting for data, and potok names the input.

With several branches, every such place is reported.

| When | What the program gets |
|---|---|
| A buffer reaches a level that the program chose | A warning with the step and the fill level. The stream goes on. |
| A buffer is full | A notice that sending has stopped, with the cause. |
| There is room again | A notice that sending goes on, with the length of the wait. |
| A live input waits longer than allowed | A `BackpressureError` with the cause, the length of the wait, the state of the buffers and the last processed key. |

Notices and errors travel on a separate path. They never wait behind the data in the full buffers.

## 7. Stored data and live inputs

**Stored data.** A full buffer is normal. The source is read more slowly, and nothing is reported as
an error.

**Live inputs.** The outside world does not slow down. The program must say how long a live input may
wait. There is no hidden default.

When the limit is passed, potok returns a `BackpressureError` and stops reading the input. Records that
were already accepted stay available, so the program can finish them or close the stream. The program
decides whether to do less work, add resources, reconnect or stop.

While an input waits, data collects in the network buffers of the system. If the other side closes the
connection, the source reports an interruption, so the gap is visible.

## 8. State

The state of every operator can be saved between two records and restored later. This includes open
windows and records that wait inside an operator. After a restore, the output is the same as without the
interruption.

## 9. Acceptance checks

Every operator passes the checks that apply to it.

| Check | What it proves |
|---|---|
| Fast source, slow reader | The number of waiting records stays within the capacities plus the records being processed. All records arrive in order. |
| One step slowed down on purpose | That step is named, also in a graph with branches. When the reader is slow, the reader is named. |
| A quiet input in a merge | The missing input is named, not a slow step. |
| A live input over its limit | `BackpressureError` arrives while the buffers are still full. Accepted records stay available. |
| Split and join | No mixed values. A graph that cannot continue ends with an error instead of hanging. |
| Save and restore | The output matches a run without an interruption. |
| Inputs with different delays | Merging and joining by event time give the same result. |

## 10. Open questions

1. **Records that go back in time.** Merging by event time needs ordered inputs. Should an earlier key
   be an error, with sorting as a separate step? That is the current preference.
2. **Completeness signal.** How should an input say that it is complete up to a given time?
3. **Async runtime.** Can the core work with any runtime, or should it use Tokio?
4. **Defining a graph.** Is chaining methods enough for graphs with branches, or is a builder needed?
5. **State format.** Who serializes saved state, and how are changes between versions handled?

Have an opinion? [Open an issue](https://github.com/obecto/potok/issues).
