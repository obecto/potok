//! A clock that counts in steps of 100 nanoseconds and is asked in single ones, like
//! `SystemTime` on some systems.

use potok::Time;

/// The number of steps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Coarse(pub u64);

impl Time for Coarse {
    /// Nanoseconds.
    type Distance = u64;

    /// Cuts the distance, as `SystemTime` does there.
    fn later(&self, distance: &u64) -> Option<Self> {
        self.0.checked_add(distance / 100).map(Coarse)
    }

    fn earlier(&self, distance: &u64) -> Option<Self> {
        let earlier = self.0.checked_sub(distance / 100).map(Coarse);
        earlier.filter(|_| distance % 100 == 0)
    }

    fn period_start(&self, step: &u64) -> Option<Self> {
        self.earlier(&(self.0 * 100 % step))
    }
}
