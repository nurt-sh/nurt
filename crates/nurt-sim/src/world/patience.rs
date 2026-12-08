//! How long a source of heavy values waits for a push beyond a frame before it gives the push up,
//! drawn apart from every other fault, so the faults a seed met before fall as they did.

use std::time::Duration;

use crate::rng::SplitMix64;

/// Pushes in a thousand beyond a frame, while faults are on, that the source gives up.
const GIVEN_UP_PER_MILLE: u64 = 250;

/// The draws of which pushes beyond a frame the source gives up, and when.
#[derive(Debug)]
pub(super) struct Patience {
    rng: SplitMix64,
}

impl Patience {
    /// Draws from `seed`.
    pub(super) fn new(seed: u64) -> Self {
        Self {
            rng: SplitMix64::new(seed),
        }
    }

    /// How long the source waits for the next push beyond a frame, where faults are on, the
    /// `faulty` world's: in one push of four, no time at all half the time, so the push is given
    /// up at the first wait its timer is fired at, and up to a tenth of a second otherwise; for as
    /// long as the push takes otherwise.
    pub(super) fn drawn(&mut self, faulty: bool) -> Option<Duration> {
        if !faulty || !self.rng.chance(GIVEN_UP_PER_MILLE) {
            return None;
        }
        let millis = if self.rng.chance(500) {
            0
        } else {
            1 + self.rng.below(100)
        };
        Some(Duration::from_millis(millis))
    }
}
