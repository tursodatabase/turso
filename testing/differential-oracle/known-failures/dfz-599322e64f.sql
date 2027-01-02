-- id: dfz-599322e64f
-- status: accepted: the TEXT of Turso is always valid UTF-8 (COMPAT.md, #7710, decided in #12782). CAST(blob AS TEXT) and blob || text give U+FFFD for bytes that are not UTF-8, and SQLite keeps the bytes
-- difference: rows differ (integer where the reference has integer)
--   Row set mismatch:
--     SQL: SELECT LENGTH(CAST(X'FF80' AS TEXT))
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [integer(2)]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [integer(1)]
SELECT LENGTH(CAST(X'FF80' AS TEXT));
