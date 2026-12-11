CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE TYPE "Odd Type" AS ENUM ('it''s', 'two words', 'Caps', 'é');

CREATE TABLE t (
    id integer PRIMARY KEY,
    m mood NOT NULL DEFAULT 'ok',
    o "Odd Type"
);
CREATE INDEX t_m ON t (m);

INSERT INTO t VALUES (1, 'happy', 'it''s'), (2, 'sad', 'two words'), (3, 'ok', NULL), (4, 'ok', 'é');

ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok';
INSERT INTO t VALUES (5, 'meh', 'Caps');
ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';

CREATE TABLE a (id integer PRIMARY KEY, ms mood[]);
INSERT INTO a VALUES (1, '{ok,blue}'), (2, NULL);
