use std::time::Duration;

use super::SourceOptions;
use crate::testing::limits::HELD_BYTES;

#[test]
fn limits_scale_with_the_clause_memory() {
    let default = SourceOptions::default();
    assert_eq!(default.clause_memory(), HELD_BYTES);
    assert_eq!(default.scaled(1 << 20), 1 << 20);
    let four = default.with_clause_memory(4 * HELD_BYTES);
    assert_eq!(four.scaled(100_000), 400_000);
    let quarter = default.with_clause_memory(HELD_BYTES / 4);
    assert_eq!(quarter.scaled(100_000), 25_000);
    let none = default.with_clause_memory(0);
    assert_eq!(none.scaled(1 << 20), 0);
    let most = default.with_clause_memory(usize::MAX);
    assert_eq!(most.scaled(usize::MAX), usize::MAX);
}

#[test]
fn time_bounds_stretch_with_the_clause_memory_and_never_shrink() {
    let minute = Duration::from_secs(60);
    let default = SourceOptions::default();
    assert_eq!(default.stretched(minute), minute);
    let four = default.with_clause_memory(4 * HELD_BYTES);
    assert_eq!(four.stretched(minute), 4 * minute);
    // A part of the default stretches a bound to the next whole time, and less keeps it.
    let more = default.with_clause_memory(HELD_BYTES + 1);
    assert_eq!(more.stretched(minute), 2 * minute);
    let quarter = default.with_clause_memory(HELD_BYTES / 4);
    assert_eq!(quarter.stretched(minute), minute);
    assert_eq!(default.with_clause_memory(0).stretched(minute), minute);
    let most = default.with_clause_memory(usize::MAX);
    let longest = 60 * u64::from(u32::MAX);
    assert_eq!(most.stretched(minute), Duration::from_secs(longest));
}
