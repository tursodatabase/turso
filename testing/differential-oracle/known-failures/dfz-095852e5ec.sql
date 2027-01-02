-- id: dfz-095852e5ec
-- status: #14702
-- difference: only Turso refuses the statement (no such table: ?)
--   Turso refuses the statement and SQLite runs it:
--     SQL: DELETE FROM t0
--     Error: no such table: tbl_mirthful_fides
CREATE TABLE t0(c0);
CREATE TRIGGER '' DELETE ON t0 BEGIN WITH '' AS (SELECT '') SELECT X'' ORDER BY CAST((SELECT '' FROM tbl_mirthful_fides) AS); END;
DELETE FROM t0;
