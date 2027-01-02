-- id: dfz-340fbe9dc4
-- status: accepted: the TEXT of Turso is always valid UTF-8 (COMPAT.md, #7710, decided in #12782). CAST(blob AS TEXT) and blob || text give U+FFFD for bytes that are not UTF-8, and SQLite keeps the bytes
-- difference: rows differ (text where the reference has text)
--   Row set mismatch:
--     SQL: SELECT HEX(X'FF' || 0)
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("EFBFBD30")]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("FF30")]
SELECT HEX(X'FF' || 0);
