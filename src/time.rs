use std::time::{Duration, SystemTime};

use crate::event::Key;

/// A key that can be moved by a distance.
///
/// Operators that calculate with time need it, such as
/// [`sort_by_time`](crate::Pipeline::sort_by_time). It is implemented for the integers, whose
/// distances are unsigned integers of the same size, and for [`SystemTime`] with [`Duration`].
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
///     fn later(&self, distance: u32) -> Option<Self> {
///         self.0.checked_add(distance).map(Frame)
///     }
/// }
/// ```
pub trait Time: Key + Ord {
    /// How far two times are apart.
    type Distance: Copy + Send + Sync + 'static;

    /// The time that is later by this distance, or `None` if it does not fit in the type. It must
    /// not wrap around, and a later time must stay later when both are moved by the same distance.
    fn later(&self, distance: Self::Distance) -> Option<Self>;
}

impl Time for SystemTime {
    type Distance = Duration;

    fn later(&self, distance: Duration) -> Option<Self> {
        self.checked_add(distance)
    }
}

macro_rules! integers {
    ($($time:ty, $distance:ty, $add:ident;)*) => {$(
        impl Time for $time {
            type Distance = $distance;

            fn later(&self, distance: $distance) -> Option<Self> {
                self.$add(distance)
            }
        }
    )*};
}

integers! {
    u8, u8, checked_add;
    u16, u16, checked_add;
    u32, u32, checked_add;
    u64, u64, checked_add;
    u128, u128, checked_add;
    usize, usize, checked_add;
    i8, u8, checked_add_unsigned;
    i16, u16, checked_add_unsigned;
    i32, u32, checked_add_unsigned;
    i64, u64, checked_add_unsigned;
    i128, u128, checked_add_unsigned;
    isize, usize, checked_add_unsigned;
}
