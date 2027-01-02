-- id: dfz-fc31ef18f8
-- status: #13731
-- difference: only the reference fails (integer overflow)
--   SQLite errored but Turso succeeded:
--     SQL: SELECT SUM(t63.c0) FROM t0 t63 JOIN t0 GROUP BY t63.c1, '' ORDER BY '' LIMIT 1
--     Error: integer overflow
CREATE TABLE t0(c0, c1);
INSERT INTO t0 VALUES (0, 0);
INSERT INTO t0 VALUES (9223372036854775807, 1);
SELECT SUM(t63.c0) FROM t0 t63 JOIN t0 GROUP BY t63.c1, '' ORDER BY '' LIMIT 1;
