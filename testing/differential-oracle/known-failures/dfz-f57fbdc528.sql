-- id: dfz-f57fbdc528
-- status: #14700
-- difference: only Turso refuses the statement (no such column: ?)
--   Turso refuses the statement and SQLite runs it:
--     SQL: UPDATE t0 SET c0 = 0
--     Error: no such column: c0
CREATE TABLE t0(c0);
CREATE TRIGGER '' UPDATE ON t0 BEGIN WITH '' AS (SELECT '') SELECT 0 ORDER BY c0; END;
UPDATE t0 SET c0 = 0;
