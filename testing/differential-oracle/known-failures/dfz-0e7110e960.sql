-- id: dfz-0e7110e960
-- status: #14699
-- difference: only the reference refuses the statement (on clause references tables to its right)
--   SQLite refuses the statement and Turso runs it:
--     SQL: SELECT 0 FROM t0 t318 JOIN t1 ON t318.c0 NATURAL FULL JOIN t0 t318
--     Error: ON clause references tables to its right
CREATE TABLE t0(c0);
CREATE TABLE t1(c1);
SELECT 0 FROM t0 t318 JOIN t1 ON t318.c0 NATURAL FULL JOIN t0 t318;
