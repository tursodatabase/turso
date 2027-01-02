-- id: dfz-1310326d3f
-- status: #14679
-- difference: only the reference refuses the statement (ambiguous column name: ?)
--   SQLite refuses the statement and Turso runs it:
--     SQL: SELECT * FROM (t0 NATURAL JOIN t0) ''
--     Error: ambiguous column name: main.t0._ROWID_
CREATE TABLE t0(c0);
SELECT * FROM (t0 NATURAL JOIN t0) '';
