-- id: dfz-cf32e46ce7
-- status: #13422
-- difference: rows differ (null where the reference has integer)
--   Row set mismatch:
--     SQL: SELECT t935.c0 FROM t0 t935 NATURAL RIGHT JOIN t0 t935
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [null]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [integer(0)]
CREATE TABLE t0(c0, c1);
INSERT INTO t0 VALUES (0, NULL);
SELECT t935.c0 FROM t0 t935 NATURAL RIGHT JOIN t0 t935;
