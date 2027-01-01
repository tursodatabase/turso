-- id: dfz-408d9a7b36
-- status: #14037
-- difference: rows differ (real where the reference has text)
--   Row set mismatch:
--     SQL: SELECT c1 FROM (SELECT SUM('') c1) WHERE NOT c1 IN (SELECT c0 FROM t0)
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [real(0.0)]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("0.0")]
CREATE TABLE t0(c0 TEXT);
SELECT c1 FROM (SELECT SUM('') c1) WHERE NOT c1 IN (SELECT c0 FROM t0);
