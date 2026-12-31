-- id: dfz-9fd339d003
-- status: #13384
-- difference: only the reference fails (integer overflow)
--   SQLite errored but Turso succeeded:
--     SQL: SELECT SUM(t175.c1) FROM (SELECT 0) JOIN t0 JOIN t0 t175 GROUP BY t175.c0, '' ORDER BY t175.c0 DESC LIMIT 1
--     Error: integer overflow
CREATE TABLE t0(c0, c1);
INSERT INTO t0 VALUES (0, 9223372036854775807);
INSERT INTO t0 VALUES (1, 0);
SELECT SUM(t175.c1) FROM (SELECT 0) JOIN t0 JOIN t0 t175 GROUP BY t175.c0, '' ORDER BY t175.c0 DESC LIMIT 1;
