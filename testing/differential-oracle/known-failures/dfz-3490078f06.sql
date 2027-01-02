-- id: dfz-3490078f06
-- status: #12710
-- difference: only Turso refuses the statement (no such table: ?)
--   Turso refuses the statement and SQLite runs it:
--     SQL: DELETE FROM t1
--     Error: no such table: aux.t0
ATTACH '' AS aux;
CREATE TABLE t0(c0);
CREATE TABLE aux.t1(c1);
CREATE TEMP TRIGGER '' DELETE ON t1 BEGIN INSERT INTO t0 VALUES (0); END;
DELETE FROM t1;
