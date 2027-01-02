-- id: dfz-fcd4f06910
-- status: #14698
-- difference: only Turso refuses the statement (no such table: ?)
--   Turso refuses the statement and SQLite runs it:
--     SQL: UPDATE t0 SET c2 = 0
--     Error: no such table: aux.t1
ATTACH '' AS aux;
CREATE TABLE aux.t0(c0);
CREATE TABLE t1(c1);
ALTER TABLE t0 ADD c2;
CREATE TEMP TRIGGER '' UPDATE ON t0 BEGIN UPDATE t1 SET c1 = 0; END;
UPDATE t0 SET c2 = 0;
