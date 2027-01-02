-- id: dfz-0344421c40
-- status: #14678
-- difference: only Turso refuses the statement (ambiguous column name: ?)
--   Turso refuses the statement and SQLite runs it:
--     SQL: SELECT * FROM (t0 JOIN t1 JOIN t0 '' USING (c0)) '' JOIN t0 t281
--     Error: ambiguous column name: c0
CREATE TABLE t0(c0);
CREATE TABLE t1(c1);
SELECT * FROM (t0 JOIN t1 JOIN t0 '' USING (c0)) '' JOIN t0 t281;
