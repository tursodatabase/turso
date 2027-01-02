-- id: dfz-cea7c136a6
-- status: accepted: the TEXT of Turso is always valid UTF-8 (COMPAT.md, #7710, decided in #12782). CAST(blob AS TEXT) and blob || text give U+FFFD for bytes that are not UTF-8, and SQLite keeps the bytes
-- difference: rows differ (text where the reference has text)
--   Row set mismatch:
--     SQL: SELECT GROUP_CONCAT(c0 ORDER BY CAST(c0 AS TEXT)) FROM t0
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("日,�")]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("�,日")]
CREATE TABLE t0(c0);
INSERT INTO t0 VALUES (X'C3');
INSERT INTO t0 VALUES ('日');
SELECT GROUP_CONCAT(c0 ORDER BY CAST(c0 AS TEXT)) FROM t0;
