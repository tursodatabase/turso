-- Writes the rows of each system catalog of the database as the `open`,
-- `insert` and `close` lines of the bki format. update.sh runs it with psql
-- on a cluster that initdb has just made, and saves the output as
-- upstream/initdb.bki.
--
-- A value is the text that PostgreSQL prints for it, in single quotes, with
-- a quote inside it written twice. NULL is _null_. Two kinds of value are
-- written as postgres.bki writes them: a boolean is t or f, and a function
-- in a regproc column is its oid.
--
-- A catalog with an oid column is in the order of the oid. Another catalog
-- is in the order of the bytes of its lines, so that the output is the same
-- on each run.
--
-- pg_statistic and pg_rewrite are left out. The generator has the reason
-- for each in ROWS_LEFT_OUT, and stops when this list and that one differ.
--
-- The generator reads one row per line. No catalog value of a new cluster
-- has a line break. If a release adds one, the generator stops at that
-- line.
\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
SET search_path = pg_catalog;
SELECT format(
    $query$SELECT %L
UNION ALL
(SELECT line FROM (
    SELECT 'insert ( ' || concat_ws(' ', %s) || ' )' AS line%s FROM pg_catalog.%I
) AS catalog_rows ORDER BY %s)
UNION ALL
SELECT %L$query$,
    'open ' || c.relname,
    (SELECT string_agg(
         format(
             $value$coalesce('''' || replace(%s, '''', '''''') || '''', '_null_')$value$,
             CASE
                 WHEN t.typname = 'bool'
                     THEN format('CASE WHEN %1$I THEN ''t'' WHEN NOT %1$I THEN ''f'' END', a.attname)
                 WHEN t.typname = 'regproc' THEN format('%I::oid::text', a.attname)
                 ELSE format('%I::text', a.attname)
             END),
         ', ' ORDER BY a.attnum)
     FROM pg_attribute a
     JOIN pg_type t ON t.oid = a.atttypid
     WHERE a.attrelid = c.oid AND a.attnum > 0),
    CASE WHEN has_oid.yes THEN ', oid AS row_oid' ELSE '' END,
    c.relname,
    CASE WHEN has_oid.yes THEN 'row_oid' ELSE 'line COLLATE "C"' END,
    'close ' || c.relname)
FROM pg_class c,
    LATERAL (SELECT EXISTS (
        SELECT 1 FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attname = 'oid' AND a.attnum = 1) AS yes) AS has_oid
WHERE c.relnamespace = 'pg_catalog'::regnamespace
    AND c.relkind = 'r'
    AND c.relname NOT IN ('pg_statistic', 'pg_rewrite')
ORDER BY c.relname COLLATE "C"
\gexec
