// Only FDW tests that opt in use these helpers, so builds without those FDWs see them as dead code
#![allow(dead_code)]

/// Asserts the single row from `from_where` has each column's `::text` value
pub(crate) fn assert_cols(
    c: &pgrx::spi::SpiClient<'_>,
    from_where: &str,
    expected: &[(&str, Option<&str>)],
) {
    let cols = expected
        .iter()
        .map(|(col, _)| format!("{col}::text"))
        .collect::<Vec<_>>()
        .join(", ");
    let rows = c
        .select(&format!("SELECT {cols} FROM {from_where}"), None, &[])
        .unwrap()
        .map(|r| {
            (1..=expected.len())
                .map(|i| r.get::<String>(i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "{from_where}: expected one row");
    let mismatches = expected
        .iter()
        .zip(&rows[0])
        .filter(|((_, want), got)| got.as_deref() != *want)
        .map(|((col, want), got)| format!("{col}: expected {want:?}, got {got:?}"))
        .collect::<Vec<_>>();
    assert!(mismatches.is_empty(), "{from_where}: {mismatches:#?}");
}
