CREATE TABLE t (a int PRIMARY KEY, b text);
CREATE TABLE u (a int, b text);
INSERT INTO t VALUES (1, 'z'), (3, 'y');
INSERT INTO u VALUES (3, 'q'), (1, 'z');
CREATE FUNCTION f(boolean) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 7';
