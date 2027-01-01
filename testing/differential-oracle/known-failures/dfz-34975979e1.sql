-- id: dfz-34975979e1
-- status: accepted: SQL does not say whether a statement evaluates an expression that it does not need. The fuzzer gives this id only with a proof: the expression fails in both engines by itself, and the engines agree when a value takes its place. Here SQLite computes abs() of the smallest integer, and Turso does not
-- difference: only the reference fails (integer overflow), from an expression that fails in both engines by itself and that the result does not need
--   SQLite errored but Turso succeeded:
--     SQL: SELECT 0 FROM t0 WHERE CASE WHEN ABS(CAST(c0 AS INTEGER)) THEN 0 END OR '7'
--     Error: integer overflow
CREATE TABLE t0(c0);
INSERT INTO t0 VALUES (-7.0e+19);
SELECT 0 FROM t0 WHERE CASE WHEN ABS(CAST(c0 AS INTEGER)) THEN 0 END OR '7';
