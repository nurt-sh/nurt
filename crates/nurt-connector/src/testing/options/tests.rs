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
