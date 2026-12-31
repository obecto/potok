use std::time::{Duration, SystemTime};

use crate::error::ErrorKind;
use crate::event::Key;

/// A key that can be moved by a distance and knows where a period starts.
///
/// Operators that calculate with time need it, such as
/// [`sort_by_time`](crate::Pipeline::sort_by_time) and [`window`](crate::Pipeline::window). It is
/// implemented for the integers, whose distances are unsigned integers of the same size, and for
/// [`SystemTime`] with [`Duration`].
///
/// In all three functions `None` means that the time does not fit in the type. They must not wrap
/// around, and a later time must stay later when both are moved by the same distance and both results
/// fit.
///
/// A distance above zero must move the time. Some types are too coarse for some of their distances,
/// such as a [`SystemTime`] that counts in steps of 100 nanoseconds. Then
///
/// - [`later`](Self::later) may cut the distance to what the type can hold, but only if two different
///   times never become equal by that. This is so when the type counts in equal steps. Sorting then
///   gives the same record order and finds the same records late, but it can send a record on a
///   little earlier.
/// - [`earlier`](Self::earlier) must return `None`. Steps that calculate a new time, such as the end
///   of a window, move forward and back again, and it is an error if that does not lead to the same
///   time. So a window is never shorter than the program says.
///
/// A program can implement it for its own types:
///
/// ```
/// use potok::Time;
///
/// /// The number of a frame in a recording.
/// #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
/// struct Frame(u32);
///
/// impl Time for Frame {
///     type Distance = u32;
///
///     fn later(&self, distance: &u32) -> Option<Self> {
///         self.0.checked_add(*distance).map(Frame)
///     }
///
///     fn earlier(&self, distance: &u32) -> Option<Self> {
///         self.0.checked_sub(*distance).map(Frame)
///     }
///
///     fn period_start(&self, step: &u32) -> Option<Self> {
///         Some(Frame(self.0 - self.0 % step))
///     }
/// }
/// ```
pub trait Time: Key + Ord {
    /// How far two times are apart. Its `Default` is the distance of zero.
    type Distance: Ord + Clone + Default + Send + 'static;

    /// The time that is later by this distance.
    fn later(&self, distance: &Self::Distance) -> Option<Self>;

    /// The time that is earlier by exactly this distance.
    fn earlier(&self, distance: &Self::Distance) -> Option<Self>;

    /// The last multiple of `step` that is not after this time, counted from the zero of the type.
    ///
    /// potok never calls it with a step of zero.
    fn period_start(&self, step: &Self::Distance) -> Option<Self>;
}

/// The time that is later by this distance, which is not zero.
///
/// It is an error if the type cannot represent it exactly. This does not rely on the type: a time
/// that does not move would otherwise give windows without an end.
pub(crate) fn exactly_later<K: Time>(time: &K, distance: &K::Distance) -> Result<K, ErrorKind> {
    exactly_later_or_never(time, distance)?.ok_or(ErrorKind::TimeOutOfRange)
}

/// The same, but `None` for a time that would come after the largest one of the type.
pub(crate) fn exactly_later_or_never<K: Time>(
    time: &K,
    distance: &K::Distance,
) -> Result<Option<K>, ErrorKind> {
    match time.later(distance) {
        Some(later) if later <= *time || later.earlier(distance).as_ref() != Some(time) => {
            Err(ErrorKind::TimeOutOfRange)
        }
        later => Ok(later),
    }
}

impl Time for SystemTime {
    type Distance = Duration;

    fn later(&self, distance: &Duration) -> Option<Self> {
        self.checked_add(*distance)
    }

    fn earlier(&self, distance: &Duration) -> Option<Self> {
        // On some systems this cuts the distance.
        let earlier = self.checked_sub(*distance)?;
        let moved = self.duration_since(earlier).ok()?;
        (moved == *distance).then_some(earlier)
    }

    /// Counted from the Unix epoch.
    fn period_start(&self, step: &Duration) -> Option<Self> {
        match self.duration_since(Self::UNIX_EPOCH) {
            Ok(after) => self.earlier(&rest(after, *step)),
            Err(before) => match rest(before.duration(), *step) {
                Duration::ZERO => Some(*self),
                rest => self.earlier(&(*step - rest)),
            },
        }
    }
}

/// What is left of a duration after as many whole steps as fit.
fn rest(duration: Duration, step: Duration) -> Duration {
    const SECOND: u128 = 1_000_000_000;
    let rest = duration.as_nanos() % step.as_nanos();
    // It is not longer than the duration, so both parts fit.
    Duration::new((rest / SECOND) as u64, (rest % SECOND) as u32)
}

macro_rules! integers {
    ($($time:ty, $distance:ty, $add:ident, $sub:ident, $rest:expr;)*) => {$(
        impl Time for $time {
            type Distance = $distance;

            fn later(&self, distance: &$distance) -> Option<Self> {
                self.$add(*distance)
            }

            fn earlier(&self, distance: &$distance) -> Option<Self> {
                self.$sub(*distance)
            }

            fn period_start(&self, step: &$distance) -> Option<Self> {
                let rest: fn($time, $distance) -> $distance = $rest;
                self.earlier(&rest(*self, *step))
            }
        }
    )*};
}

macro_rules! unsigned {
    ($($time:ty)*) => {
        integers! { $($time, $time, checked_add, checked_sub, |time, step| time % step;)* }
    };
}

macro_rules! signed {
    ($($time:ty, $distance:ty;)*) => {
        integers! { $(
            $time, $distance, checked_add_unsigned, checked_sub_unsigned, |time, step| {
                match time.unsigned_abs() % step {
                    rest if time < 0 && rest > 0 => step - rest,
                    rest => rest,
                }
            };
        )* }
    };
}

unsigned! { u8 u16 u32 u64 u128 usize }
signed! { i8, u8; i16, u16; i32, u32; i64, u64; i128, u128; isize, usize; }
