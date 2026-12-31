//! Pipelines over asynchronous streams.
//!
//! Start with any [`futures::Stream`](futures_core::Stream), turn it into a [`Pipeline`] with
//! [`IntoPipeline`], and add operators. The result is a stream again.
//!
//! ```
//! use futures::TryStreamExt;
//! use potok::prelude::*;
//!
//! #[derive(Clone)]
//! struct Reading {
//!     time: u64,
//!     celsius: f64,
//! }
//!
//! # futures::executor::block_on(async {
//! let hall = vec![Reading { time: 1, celsius: 20.0 }, Reading { time: 4, celsius: 26.0 }];
//! let yard = vec![Reading { time: 2, celsius: 28.0 }, Reading { time: 3, celsius: 27.0 }];
//!
//! let hall = futures::stream::iter(hall).keyed(|r| r.time).named("hall");
//! let yard = futures::stream::iter(yard).keyed(|r| r.time).named("yard");
//! let warm = hall.merge(yard).map(|r| r.celsius).filter(|c| *c > 25.0);
//!
//! assert_eq!(warm.try_collect::<Vec<_>>().await?, [28.0, 27.0, 26.0]);
//! # Ok::<(), potok::Error>(())
//! # }).unwrap();
//! ```
//!
//! This is a preliminary version, so the interface may still change. The README lists what works today
//! and what is still to come.
//!
//! # Features
//!
//! - `tokio`: an implementation of [`Runtime`] for Tokio, and `buffer`, `live_buffer` and
//!   `retry`, which use it. Without this feature potok does not depend on any runtime.

mod buffer;
mod chunks;
mod combine;
mod concat;
mod error;
mod event;
mod function;
mod graph;
mod group;
mod join;
mod list;
mod map_async;
mod merge;
mod pipeline;
mod retry;
mod runtime;
mod select;
mod sort;
mod time;
mod turn;
mod watch;
mod window;

pub use error::{BoxError, Error, ErrorKind, Step};
pub use event::{Event, EventResult, Key, Unkeyed};
pub use function::{Out, stream};
pub use graph::{CanFail, GroupHandle, Handle, SessionHandle, WindowHandle};
pub use group::Groups;
pub use list::{MergeList, UnionList, merge, union};
pub use map_async::TryMapAsync;
pub use pipeline::{Boxed, Input, IntoPipeline, Pipeline, TryMap, from_events, try_from_events};
#[cfg(feature = "tokio")]
pub use retry::retry;
pub use retry::retry_on;
pub use runtime::Runtime;
#[cfg(feature = "tokio")]
pub use runtime::TokioRuntime;
pub use sort::Sorted;
pub use time::Time;
pub use watch::{BufferState, Source, Watch, WatchedError, WatchedStep};
pub use window::{Sessions, Window, Windows};

/// The names that most programs need.
pub mod prelude {
    pub use crate::{Event, Handle, IntoPipeline, Pipeline, Runtime, merge, stream, union};
}
