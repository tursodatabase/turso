-- id: dfz-2803087e8b
-- status: accepted: DISTINCT, GROUP BY and UNION keep one of several equal rows, and SQL does not say which one. The fuzzer gives this id only with a proof: each row of Turso is a row that SQLite gives for the statement without DISTINCT
-- difference: rows differ (another one of several equal rows, such as 0 where the reference keeps 0.0)
--   Row set mismatch:
--     SQL: SELECT DISTINCT c1 * '' FROM t0 ORDER BY c0 NULLS LAST
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [real(0.0)]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [integer(0)]
CREATE TABLE t0(c0, c1);
INSERT INTO t0 VALUES (1, 0.0);
INSERT INTO t0 VALUES (0, 0);
CREATE INDEX i0 ON t0(c0);
SELECT DISTINCT c1 * '' FROM main.t0 ORDER BY c0 NULLS LAST;
