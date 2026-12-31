# Turso Postgres Manual

## The SQL language

### `ALTER TABLE ... ENABLE ROW LEVEL SECURITY` — turn on row-level security

**Synopsis:**

```sql
ALTER TABLE name ENABLE ROW LEVEL SECURITY
ALTER TABLE name DISABLE ROW LEVEL SECURITY
```

**Description:**

`ENABLE ROW LEVEL SECURITY` turns on row-level security for a table, and
`DISABLE ROW LEVEL SECURITY` turns it off. The `relrowsecurity` column of
`pg_class` shows which tables have it.

A table with row-level security shows a role that is neither a superuser nor
the table's owner only the rows that the table's policies allow it, which
`CREATE POLICY` defines. Without policies, the role sees no rows, as in
PostgreSQL. The policies apply wherever the table appears in a query: in
joins, subqueries, common table expressions and `COPY ... TO STDOUT`.
In a `LEFT JOIN`, the columns of a row the role may not see read as NULL.
The policies also limit which rows the role may insert, update and delete.
Superusers and the table's owner see and write every row.

**Parameters:**

- `name`: The name of an existing table, optionally qualified with its schema.

**Notes:**

Virtual tables that show the database file itself can only be read by a
superuser.

`SET ROLE` applies to the statements that start after it. A statement that
is already running, such as a query a superuser started and is still reading
rows from, keeps the role it started with until it finishes.

Enabling row-level security for a table that already has it, or disabling it
for a table that does not, does nothing. Renaming a table keeps its row-level
security, and a new table created with the name of a dropped table starts
without it.

Only the owner of a table or a superuser may enable or disable its row-level
security.

`FORCE ROW LEVEL SECURITY` and `NO FORCE ROW LEVEL SECURITY` are not
supported.

**Examples:**

```sql
CREATE TABLE accounts (id int, owner text);
ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
SELECT relname, relrowsecurity FROM pg_class WHERE relname = 'accounts';
```

```
 relname  | relrowsecurity
----------+----------------
 accounts | t
(1 row)
```

### `CREATE POLICY` — define a row-level security policy for a table

**Synopsis:**

```sql
CREATE POLICY name ON table_name
    [ AS { PERMISSIVE | RESTRICTIVE } ]
    [ FOR { ALL | SELECT | INSERT | UPDATE | DELETE } ]
    [ TO { role_name | PUBLIC | CURRENT_ROLE | CURRENT_USER | SESSION_USER } [, ...] ]
    [ USING ( using_expression ) ]
    [ WITH CHECK ( check_expression ) ]
```

**Description:**

`CREATE POLICY` defines which rows of a table the roles it names may read
and write. It matters once `ALTER TABLE ... ENABLE ROW LEVEL SECURITY` is on
for the table.

A role reads the rows for which the `USING` expression of at least one
permissive policy is true and the `USING` expressions of all restrictive
policies are true, counting only the policies `FOR ALL` and `FOR SELECT` that
name the role or `PUBLIC`. Without a permissive policy, it reads no rows.

Writes work as in PostgreSQL, with the policies `FOR ALL` and for the
command:

- `UPDATE` and `DELETE` change only the rows that pass the `USING`
  expressions of the `UPDATE` or `DELETE` policies, combined in the same
  way. When the statement reads the table's columns, in `WHERE`, in `SET`
  or in `RETURNING`, directly or in a subquery that refers to the table,
  the rows must also pass the `SELECT` policies.
- A new row that `INSERT` or `UPDATE` writes must pass the `WITH CHECK`
  expressions of the `INSERT` or `UPDATE` policies, or their `USING`
  expressions where they have none, and the `SELECT` policies when the
  statement has `RETURNING`. Otherwise the statement fails with
  `new row violates row-level security policy for table` (SQLSTATE 42501),
  naming the restrictive policy when one of those fails. A check that is
  NULL fails. `INSERT ... ON CONFLICT` checks every row it proposes, also
  the ones that conflict.
- `INSERT ... ON CONFLICT DO UPDATE` checks the row that conflicts against
  the `USING` expressions of the `UPDATE` and `SELECT` policies, before the
  `WHERE` of `DO UPDATE`, as PostgreSQL 18.7 and later do, and fails with `new row violates row-level
  security policy (USING expression)` instead of skipping it. The row the
  update writes is checked as for `UPDATE`.

The policies are checked on each row before the other conditions of a query,
so a condition of the query, or a function it calls, never sees a row the
role may not read.

**Parameters:**

- `name`: The name of the policy, unique among the policies of the table.
- `table_name`: The name of an existing table, optionally qualified with its
  schema. Materialized views cannot have policies.
- `PERMISSIVE`, `RESTRICTIVE`: How the policy combines with the others, as
  described above. The default is `PERMISSIVE`.
- `FOR`: The command the policy applies to. The default is `ALL`.
- `TO`: The roles the policy applies to. The default is `PUBLIC`, every role.
  `CURRENT_ROLE`, `CURRENT_USER` and `SESSION_USER` name the role at the time
  the policy is created. As in PostgreSQL, a policy for a role also applies
  to every role that has its privileges, such as a member with `INHERIT`
  (see `GRANT` of roles).
- `using_expression`: Which existing rows the policy shows. It can use the
  columns of the table, written alone, with the table's name, or with the
  schema and table names, role keywords such as `current_user`, and scalar
  functions.
  It can also use a subquery without `FROM`, such as
  `(SELECT current_setting('app.user_id'))`.
- `check_expression`: Which new rows the policy lets a role write. It can use
  what `using_expression` can.

**Notes:**

Only the owner of the table or a superuser may create its policies.

Row-level security does not limit the table's owner, or a role with the
owner's privileges, such as a member of the owner with `INHERIT`.

A new row is checked against the policies after its `NOT NULL` constraints,
not before as in PostgreSQL, so a row that breaks both reports the `NOT
NULL` constraint.

`TRUNCATE` is not subject to the policies, as in PostgreSQL: a role with the
`TRUNCATE` privilege empties the whole table.

Policies cannot use subqueries with `FROM`, parameters, aggregate or window
functions, or generated columns that are computed when they are read. A
policy can call a function made with `CREATE FUNCTION`. The policy keeps
the call, so `CREATE OR REPLACE FUNCTION` changes what the policy lets
through, as in PostgreSQL, and `DROP FUNCTION` fails while a policy calls
the function. A column that a policy uses cannot be renamed, dropped or
changed, unlike in PostgreSQL, which renames it in the policy too. Renaming
the table keeps its policies, and dropping the table drops them.

A policy whose expression is nested too deeply, such as a hundred conditions
joined with `OR`, is rejected; write it with `IN` instead.

As in PostgreSQL, a function that a policy calls, such as
`current_setting('app.user_id')`, runs for each row that the policy checks,
and a subquery such as `(SELECT current_setting('app.user_id'))` that reads
no column of the row runs once per query, so writing the call as a subquery
is cheaper on large tables.

`pg_policy` lists the policies, with oids that stay the same for as long as
the policy exists. Its `polqual` and `polwithcheck` columns hold the
conditions in a form that only tursopg reads, and
`pg_get_expr(polqual, polrelid)` prints them as PostgreSQL prints them, with
every operator in parentheses and casts such as `'x'::text` and
`(1)::numeric`. A call of a function made with `CREATE FUNCTION` is printed
with the schema of the function when the search path does not find the
function without it, as in PostgreSQL. A condition that tursopg cannot print
fails with `0A000` when it is read. `pg_policies` shows the same
policies by schema, table and role names, with their conditions printed the
same way.

`pg_get_expr(conbin, conrelid)` prints the `CHECK` constraints in
`pg_constraint` the same way: `CHECK (owner LIKE 'a%')` is shown as
`(owner ~~ 'a%'::text)`, and `pg_get_constraintdef` shows it as
`CHECK ((owner ~~ 'a%'::text))`. `pg_get_constraintdef(oid, true)` removes
parentheses as PostgreSQL's pretty printing does.

`pg_get_expr(adbin, adrelid)` prints the column defaults and the expressions
of generated columns in `pg_attrdef` the same way too. As in PostgreSQL, the
cast of the whole default to the column's type is not printed, so
`DEFAULT 7` in a `bigint` column is shown as `7`, and a quoted constant
takes the type of its column: `DEFAULT 'x'` is shown as `'x'::text`, and
`DEFAULT '2020-01-01'` in a `date` column as `'2020-01-01'::date`.

Materialized views store the rows of their query when they are refreshed, so
a role that reads a materialized view built on a table with row-level
security sees the rows that were stored, as in PostgreSQL.

**Examples:**

```sql
CREATE TABLE docs (id int, owner text, title text);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_docs ON docs FOR SELECT USING (owner = (SELECT current_user));
GRANT SELECT ON docs TO alice;
```

### `DROP POLICY` — remove a row-level security policy from a table

**Synopsis:**

```sql
DROP POLICY [ IF EXISTS ] name ON table_name
```

**Description:**

`DROP POLICY` removes the policy `name` from the table. With `IF EXISTS`, a
policy or table that does not exist is not an error.

Only the owner of the table or a superuser may drop its policies.

`CASCADE` and `RESTRICT` are not supported.

**Examples:**

```sql
DROP POLICY own_docs ON docs;
```

### `CREATE FUNCTION` — define a function in SQL

```sql
CREATE [ OR REPLACE ] FUNCTION name ( [ [ argname ] argtype [, ...] ] )
    RETURNS rettype
    LANGUAGE sql
    [ IMMUTABLE | STABLE | VOLATILE ]
    AS 'SELECT expression'
```

Defines a function whose value is one SQL expression. The body is one
`SELECT` of one expression, without `FROM` or any other clause. The body
reads a parameter by its name or as `$1`, `$2`, and so on.

```sql
CREATE FUNCTION add_one(x int) RETURNS int LANGUAGE sql IMMUTABLE
    AS 'SELECT x + 1';

CREATE FUNCTION current_tenant() RETURNS int LANGUAGE sql STABLE
    AS $$ SELECT nullif(current_setting('app.tenant', true), '')::int $$;

SELECT * FROM notes WHERE tenant = current_tenant();
```

tursopg does not run the function when it is called. It puts the body's
expression where the call is, with each argument in place of its parameter.
PostgreSQL does the same with such functions. tursopg also casts the
expression to the return type, and each argument to the type of its
parameter. The planner sees the expression, so `tenant = current_tenant()`
can use an index on `tenant`.

Because of this, some things that PostgreSQL accepts are errors with
SQLSTATE `0A000`:

- A language other than `sql` and `plpgsql`, and a body written with
  `RETURN` or `BEGIN ATOMIC`. In `plpgsql`, only trigger functions are
  supported (see the next section).
- A body that is not one `SELECT` of one expression: one with `FROM`,
  several statements, or `INSERT`, `UPDATE` or `DELETE`.
- A subquery in the body, such as `SELECT (SELECT max(id) FROM t)`. A body
  cannot read a table. PostgreSQL runs such a body as a query of its own
  for each call, and tursopg can only put a body where the call is.
- An aggregate or window function in the body, such as `sum(x)`,
  `stddev(x)` or `mode() WITHIN GROUP (ORDER BY x)`.
- A function that calls itself, directly or through other functions. A
  call of it fails. `CREATE FUNCTION` fails for a new function whose body
  calls the function, because the function does not exist when tursopg
  checks the body. PostgreSQL creates the function in each case, and a call
  of it fails there too.
- An expression that is nested more than 48 levels deep with the bodies
  of its functions in place of the calls. Each `(`, operator, cast and
  call is a level, in the statement and in each body. The statement fails,
  and so does `CREATE FUNCTION` for a body that makes such a call.
- A call that stands for more than 10000 expressions with the bodies of
  its functions in place of the calls. Each operator, cast, call, name and
  literal is an expression. A body that reads a parameter more than once
  has a copy of the argument for each time, so with a body that reads `x`
  100 times, `f(f(concat('a', 'b')))` has 10000 copies of the `concat`
  call. The statement fails, and so does `CREATE FUNCTION` for a body that
  makes such a call.
- An uppercase letter or a dot in the name of the function or of its
  schema.
- A function in the schema `pg_catalog` or `information_schema`.
- A call of a function in a generated column, or in the `CHECK` or `DEFAULT`
  of a domain.
- `CREATE OR REPLACE FUNCTION` of a function that an index uses, in an
  index expression or in the `WHERE` of a partial index, directly or
  through the body of another function. PostgreSQL keeps the keys that the
  index has for the rows. tursopg computes the key of a row again with the
  new body when it deletes the row, and does not find the old key. A new
  function, and a function that no index uses, can get a new body.
- `RETURNS SETOF`, `RETURNS TABLE`, `RETURNS void`, and `OUT`, `INOUT` and
  `VARIADIC` parameters, and defaults for parameters.
- Parameters and results written with `%TYPE`.
- `SECURITY DEFINER`, `SET`, `SUPPORT`, `TRANSFORM`, `WINDOW`, and `STRICT`
  on a function with parameters.
- Two functions of one schema with the same name and the same number of
  parameters. Functions with different numbers of parameters can share a
  name.
- A call whose argument can give a different value each time it is
  computed, such as `random()`, for a parameter that the body reads more
  than once. PostgreSQL computes the argument once. A function that
  PostgreSQL declares `STABLE` or `IMMUTABLE`, such as `now()` or
  `current_setting()`, an aggregate and a window function are accepted in
  such an argument. A `VOLATILE` function, such as `random()` or
  `clock_timestamp()`, and a subquery are refused. For a function made
  with `CREATE FUNCTION` in such an argument, what its body calls decides,
  not its declaration: a `STABLE` function whose body calls `random()` is
  refused, and a `VOLATILE` function whose body calls no such function is
  accepted.

A call with `DISTINCT`, `ORDER BY`, `FILTER` or `OVER` is an error with
SQLSTATE `42809`, as in PostgreSQL, because the function is not an
aggregate or window function.

The body is checked when the function is created: a function, table or
column that it names has to exist. This is also so when
`check_function_bodies` is off, where PostgreSQL does not check the body.
The value that the body selects is converted
to the return type as an assignment is, and a body whose type has no
assignment cast to the return type fails with `42P13`, as in PostgreSQL. A
length or scale in the return type or in the type of a
parameter, as in `varchar(2)` or `numeric(5,1)`, has no effect, as in
PostgreSQL.

A call chooses its function by the types of the arguments, among the
functions of the name in the schemas of the search path, as in PostgreSQL:
`add_one(1.5)` for `add_one(x int)` fails with `42883`. Parameters and
results can have array, enum, domain and polymorphic types, such as
`anyelement`.

A default, a `CHECK` constraint or a view that calls a function without a
schema keeps the function that the name finds when it is created, as in
PostgreSQL. A later change of the search path does not change it. A
`CREATE TABLE` or `ALTER TABLE` statement whose defaults and `CHECK`
constraints call functions of two schemas by one name without a schema, such
as `abs(1, 2)` of `public` and `abs(v)` of `pg_catalog`, fails with `0A000`.
Write the schema in one of the calls.

The body of a function that a default or a `CHECK` constraint calls must
name each function and each sequence of a user with its schema, as in
`nextval('public.s')`. A stored default or constraint is read with no
search path of a session, where PostgreSQL reads the body with the search
path of the session that calls the function. A `CREATE TABLE`, `ALTER
TABLE`, `CREATE FUNCTION`, `CREATE OR REPLACE FUNCTION` or `DROP FUNCTION`
statement after which a stored default or constraint cannot be read fails
with `0A000` and changes nothing.

tursopg stores the expressions of an index, a generated column, a default,
a `CHECK` constraint and a policy as text. It finds the functions that the
text names again each time it loads the schema. PostgreSQL stores each
expression with the oid of each function that it calls. The two give the
same function, because tursopg refuses a second function with the name and
the number of parameters of a function of the same schema or of a built-in
function (see the list above). As in PostgreSQL, an index keeps the keys that
it has when `CREATE OR REPLACE FUNCTION` changes the body of a function that
its expression calls. `REINDEX` is not supported: drop the index and create
it again after such a change.

A function is created in the schema that its name gives, or else in the
first schema of the search path. A call without a schema finds a built-in
function of that name first, then looks in the schemas of the search path.
`CREATE OR REPLACE` keeps the function's oid and cannot change its return
type or the name of a parameter. A role needs `CREATE` on the schema to
create a function, and the function belongs to that role. Only its owner, a
role with the owner's privileges, or a superuser replaces or drops a function.
Every role may call a function, and the body runs with the privileges of the
caller.

Functions are listed in `pg_proc`. Creating a function can be rolled back.

### `CREATE FUNCTION ... LANGUAGE plpgsql` — define a trigger function

```sql
CREATE [ OR REPLACE ] FUNCTION name () RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN RETURN NEW; END $$
```

Defines a trigger function in PL/pgSQL. When the function is created,
tursopg compiles its body with the PL/pgSQL compiler of PostgreSQL. A body
that does not compile gets the error of the compiler, with the SQLSTATE and
the HINT of PostgreSQL, such as `42601` for a syntax error. A body that has
the word `DECLARE` and does not compile gets `0A000`: the compiler in tursopg
has no catalog, so it can refuse a body that PostgreSQL compiles, such as one
with a variable of a domain type. A body that nests too deeply for the parser
of tursopg, such as 700 blocks in each other, also gets `0A000`. With
`check_function_bodies` off, PostgreSQL does not compile the body and accepts
the function. tursopg needs the compiled body, so it compiles the body also
then, and a body that does not compile gets `0A000`.

The body can assign to columns of `NEW`, run `IF` and `CASE`, raise an error
with `RAISE EXCEPTION`, and return `NEW`, `OLD` or `NULL`, and a trigger runs
it (see `CREATE TRIGGER`):

```sql
CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at := now();
  NEW.email := lower(NEW.email);
  RETURN NEW;
END $$;
```

An assignment `NEW.column := value`, or `NEW.column = value`, sets a column
of the row that the statement writes. The value can read `NEW.column` and
`OLD.column`, and a later assignment and a later trigger read the new
value. The value is converted to the type of the column as PL/pgSQL
converts it: with an implicit or an assignment cast when one exists, and else
through text, so `NEW.f := 1` stores `true` in a `boolean` column. Then the
type modifier of the column applies. An assignment to a generated column has
no effect on the row, as in PostgreSQL.

PostgreSQL reports an error of an assignment, of a condition of an `IF`, of
a selector or a value of a `CASE`, or of a parameter or an option of
`RAISE EXCEPTION`, when a row fires the trigger, such as `42703` for a field that `NEW` or `OLD` does not have.
tursopg reports it when it prepares the statement that fires the trigger,
also when the statement changes no row or does not take the branch.

A value finds a table without a schema by the search path, as a statement
does. tursopg takes the search path when it prepares the statement that
fires the trigger, and PostgreSQL takes it when the trigger fires. The
value reads a table with the privileges of the role that fires the
trigger, as in PostgreSQL: the role needs SELECT on the table and USAGE on
its schema.

`RAISE EXCEPTION 'format', parameter, ...` fails the statement that fires
the trigger with SQLSTATE `P0001`, and the statement keeps none of its
changes. Each `%` of the format is the text of the next parameter, which the
output function of its type writes, so `true` is `t`. A parameter that is
`NULL` is `<NULL>`, and `%%` is `%`. The options `USING MESSAGE = ...`,
`DETAIL = ...` and `HINT = ...` give the parts of the error, and
`ERRCODE = '22012'` and `RAISE SQLSTATE '22012'` give its SQLSTATE. The
code `00000` gives `P0001`, as in PostgreSQL. Without a message, the message
is the SQLSTATE. An `ERRCODE` that is not a SQLSTATE,
such as the name of a condition, fails with `0A000` when the `RAISE` runs,
because tursopg does not have the names of the conditions. An option that is
`NULL` fails with `22004`. The body computes the parameters first, then the
options in their order:

```sql
CREATE FUNCTION refuse_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'invoice % cannot be deleted', OLD.id
    USING HINT = 'Cancel the invoice instead.';
END $$;
```

PostgreSQL checks each option before it computes the next one, and tursopg
checks the options after it computes all of them. So a `RAISE` with two
mistakes, such as an option that is `NULL` before an option that divides by
zero, can fail with a different error than in PostgreSQL.

`IF condition THEN ... ELSIF condition THEN ... ELSE ... END IF` runs the
statements of the first condition that is true. A condition that is `NULL`
is not true, and an `ELSIF` condition is computed only when no earlier
condition is true. A condition is converted to `boolean` as the value of an
assignment is, so `1` is true, `0` is false, and `2` fails with `22P02`.
A `RETURN` or a `RAISE EXCEPTION` ends the function, and the statements
after it do not run.

An expression can read the TG_ variables, which describe the trigger:
`TG_NAME`, `TG_WHEN`, `TG_LEVEL`, `TG_OP`, `TG_RELID`, `TG_TABLE_NAME`,
`TG_RELNAME`, `TG_TABLE_SCHEMA`, `TG_NARGS` and `TG_ARGV`. They have the
types and the values of PostgreSQL: `TG_ARGV` is the `text[]` of the
arguments of the trigger, with the first index 0, and `NULL` without
arguments. A table that `ALTER TABLE` renames gives its new name. An
assignment such as `TG_OP := 'X'` changes a TG_ variable, and the reads
after it give the new value. The name of the function is the label of the
TG_ variables, as in `my_function.TG_OP`.

`CASE selector WHEN value, ... THEN ... ELSE ... END CASE` computes the
selector one time, and runs the statements of the first `WHEN` part with a
value equal to it, as `selector IN (values)` compares them. One query in
parentheses, as in `WHEN (SELECT a FROM t)`, gives the rows of the query as
the values. A `NULL`
selector is equal to no value. `CASE WHEN condition THEN ... END CASE` runs
the statements of the first condition that is true, as `IF` does. A `CASE`
without `ELSE` fails with `20000` (`case not found`) when no `WHEN` part
matches.

A block can declare variables, and can be in another block, with a label
such as `<<outer>>`. `DECLARE x int := 1;` gives a variable its default
when the block starts, in the order of the declarations, and a variable
without one is `NULL`. `:=`, `=` and `DEFAULT` give a default, and
`x := value` or `x = value` assigns a variable. A value is converted to the
type of the variable as the value of an assignment to `NEW` is. A variable
declared `NOT NULL` fails with `22004` when it gets `NULL`, and a variable
declared `CONSTANT` cannot be assigned. An expression reads `x` from the
innermost block that declares it, and `outer.x` from the block with the
label `outer`. A variable hides the TG_ variable of the same name. The name
of a type, such as `date`, finds the type on the search path, as in a cast,
when the statement that fires the trigger is prepared. PostgreSQL finds it
one time in a session, when it first compiles the function, so after a
change of `search_path` tursopg can give the variable another type than
PostgreSQL. A key word, such as `int`, names a type of `pg_catalog`.
`x t.c%TYPE` gives `x` the type of the column `c` of the table `t`, with
its type modifier, and `y x%TYPE` the type of the variable `x`. As in
PostgreSQL, `b.x%TYPE` names the variable `x` of the block with the label
`b`, or the TG_ variable `x` when `b` is the name of the function, before
the column `x` of the table `b`. `new.a%TYPE` names the table `new`, and
`found%TYPE` is `boolean`. The table of `%TYPE` is found on the search
path, and the role needs no privilege on it. tursopg finds the table and
the column when it prepares the statement that fires the trigger, where
PostgreSQL finds them when `CREATE FUNCTION` runs.

A statement that fires the trigger fails with `0A000` when it is prepared
for these assignments, for these conditions of `IF` and `CASE`, for these
selectors and values of `CASE`, and for these parameters and options of
`RAISE EXCEPTION`:

- An assignment in a `DELETE` trigger. PostgreSQL gives `NEW` as a `NULL`
  row there, and an assignment makes it a row.
- A value that reads `OLD` in an `INSERT` trigger, or `NEW` in a `DELETE`
  trigger. PostgreSQL gives these rows as `NULL` rows there.
- A value that reads a stored generated column of `NEW`. PostgreSQL gives
  `NULL` for it, because it computes the column after the `BEFORE`
  triggers.
- A value with a set-returning function, such as `generate_series(1, 3)`.
  PostgreSQL gives `NULL` when the function returns no row, and fails with
  `21000` when it returns more than one row.
- A value with a subquery in a function that is `STABLE` or `IMMUTABLE`.
  Such a function reads the tables as the statement found them, and does not
  see the rows that the statement wrote before. In tursopg, the subquery
  sees them.

PostgreSQL refuses a call of a trigger function in SQL with
`0A000` when the call runs, and refuses many uses of its result before that.
tursopg refuses each call with `0A000` when it prepares the statement, also
a call that does not run.

These are errors with SQLSTATE `0A000`:

- A function in `plpgsql` that does not return `trigger` or that has
  parameters, and `RETURNS SETOF trigger`. tursopg does not compile the body of
  such a function.
- An `EXCEPTION` section, and each statement other than a block, an
  assignment, `IF`, `CASE`, `RAISE EXCEPTION`, `RETURN NEW`, `RETURN OLD`
  and `RETURN NULL`.
- A declaration that libpg_query does not keep whole: `ALIAS FOR`, a type
  with a modifier, such as `varchar(3)`, `numeric(5,2)` or `char`, which is
  `char(1)`, and `COLLATE`. Also a variable of `record`, of a row type,
  such as `t%ROWTYPE`, or of a type that is not built in, such as a domain,
  a cursor, and a variable named `new` or `old`.
- A `%TYPE` of a name in quotes with a dot, such as `"a.b".c%TYPE`, of a
  system column, such as `t.ctid%TYPE`, or of a column of a relation that
  is not a table, such as an index, a sequence or `pg_class`, and an array
  of a `%TYPE`, such as `t.a%TYPE[]`.
- A `RAISE` of another level, such as `RAISE NOTICE`, because the server
  cannot send the notice. A `RAISE` of the name of a condition, such as
  `RAISE unique_violation`, because tursopg does not have the names of the
  conditions, and the options `COLUMN`, `CONSTRAINT`, `DATATYPE`, `TABLE`
  and `SCHEMA`. An option that is given two times, such as `MESSAGE` after
  a format, which PostgreSQL refuses with `42601` when the `RAISE` runs. A
  bare `RAISE`, and a `RAISE` whose format is `''`.
- An assignment to `OLD`, to the whole row `NEW`, to an element of an
  array, such as `TG_ARGV[0]`, or to a field of a field.
- A variable in a query, such as `EXISTS (SELECT 1 FROM log WHERE op =
  TG_OP)`, where a column of a table of the query can have the same name.
- A value of an assignment, a condition of an `IF` or a `CASE`, a selector
  or a value of a `CASE`, or a parameter or an option of a `RAISE`, that
  reads a variable that the expression cannot read, such as `FOUND`, a
  variable of a block that ended, or a variable declared after the default
  that reads it, that reads the whole row `NEW` or
  `OLD`, a system column or a parameter, or that is a query with `FROM` or
  another clause, such as `NEW.b := v FROM t`. Also a query in the value
  that names a table or an alias `new` or `old` in any case, a qualifier
  that differs from `new` or `old` only in case, such as `"NEW".a`, and a
  query in the value with `ORDER BY`, `GROUP BY` or `DISTINCT ON` whose
  result has a field of `NEW` or `OLD` without an alias.
- `SECURITY DEFINER`, `SET`, `SUPPORT`, `TRANSFORM` and `WINDOW`.
- A function whose compilation looks up an object, such as a variable of a
  type in a schema other than `pg_catalog` and `public`, or a result type
  written with `%TYPE`.

A trigger function is listed in `pg_proc`, with the language `plpgsql`.
`DROP FUNCTION` and `CREATE OR REPLACE FUNCTION` work as they do for a
function in SQL.

### `DROP FUNCTION` — remove a function

```sql
DROP FUNCTION [ IF EXISTS ] name [ ( [ argtype [, ...] ] ) ] [, ...]
```

Removes functions made with `CREATE FUNCTION`. With an argument list, the
function whose parameters have those types is removed. The types are
compared by name, without their schema. Without a list, the name has to
belong to one function. A function that the statement names twice is
dropped once.

A built-in function of PostgreSQL, such as `lower(text)`, cannot be
dropped: the statement fails with `2BP01`, as in PostgreSQL, also with
`IF EXISTS`. A function that does not exist is reported before the role is
checked, as in PostgreSQL.

`DROP FUNCTION` fails with `2BP01` while a default or a `CHECK` constraint
calls the function, as in PostgreSQL. The error names each object that calls
it. With `CASCADE`, PostgreSQL
drops that default or constraint too; tursopg fails with `0A000`.
Drop the object that calls the function first. The body of another function
that calls the function does not keep it: as in PostgreSQL, the function is
dropped, and a call of the other function then fails.

A trigger that executes the function, or whose `WHEN` condition calls it,
also makes `DROP FUNCTION` fail with `2BP01`. With `CASCADE`, the trigger is
dropped with the function, as in PostgreSQL, but without a NOTICE.

`DROP SCHEMA` needs `CASCADE` for a schema that has functions. It fails with
`0A000` while an object of another schema calls one of them. A trigger of a
table in another schema that executes one of them is dropped.

### `CREATE TRIGGER` — define a trigger

```sql
CREATE TRIGGER name BEFORE { INSERT | UPDATE [ OF column_name [, ...] ] | DELETE }
    ON table_name FOR EACH ROW
    [ WHEN ( condition ) ]
    EXECUTE { FUNCTION | PROCEDURE } function_name ( [ argument [, ...] ] )
```

Defines a trigger that executes a trigger function, which `CREATE FUNCTION
... LANGUAGE plpgsql` defines, for each row that the event changes. The
arguments are strings, numbers or names, which the function gets as text.
The trigger is listed in `pg_trigger`, and `pg_get_triggerdef` gives its
statement. It depends on its function and on its table in `pg_depend`. A
trigger name is unique for each table.

A trigger of `UPDATE OF` fires only for an `UPDATE`, or an `INSERT ... ON
CONFLICT DO UPDATE`, whose `SET` list names a column of its list. A column
that a `BEFORE` trigger changes does not count. As in PostgreSQL, a generated
column in the list makes the trigger fire for each `UPDATE` of the table.
`pg_trigger.tgattr` has the numbers of the columns of the list, and the
trigger depends on each of these columns in `pg_depend`. `ALTER TABLE ...
RENAME COLUMN` keeps the trigger on its column, and `pg_get_triggerdef` gives
the new name. `ALTER TABLE ... DROP COLUMN` of a column of the list fails with
`2BP01`. With `CASCADE`, PostgreSQL drops the trigger too, and tursopg fails
with `0A000`.

A trigger with a `WHEN` condition runs the function only for a row where the
condition is true. The condition reads the columns of the row as
`NEW.column` and `OLD.column`. It runs after the earlier triggers of the row,
and reads the row that they return. No condition runs for a row that an
earlier trigger skips. As in PostgreSQL, the condition cannot read `OLD` in an
`INSERT` trigger, `NEW` in a `DELETE` trigger, or a system column or a
generated column of `NEW`, and it cannot have a subquery, an aggregate, a
window function or a set-returning function. A column without `NEW` or `OLD`
is ambiguous. The trigger depends on each column that the condition reads and
on each function that it calls: `DROP COLUMN` and `DROP FUNCTION` fail with
`2BP01`. `RENAME COLUMN` keeps the condition on its columns, and
`pg_get_triggerdef` gives the new names. `pg_trigger.tgqual` has the
condition as the typed tree of tursopg, not as the node tree of PostgreSQL.

A statement that fires the trigger runs the function for each row, before
it writes or deletes the row. The triggers of a row run in the order of
their names. The first `RETURN` of the function decides what the statement
does with the row:

| `RETURN` | `INSERT` | `UPDATE` | `DELETE` |
|---|---|---|---|
| `NEW` | inserts the row | updates the row | skips the row |
| `OLD` | skips the row | writes the old row | deletes the row |
| `NULL` | skips the row | skips the row | skips the row |

`OLD` is `NULL` in an `INSERT` trigger, and `NEW` is `NULL` in a `DELETE`
trigger. A row that the statement skips is not changed and not counted,
and the later triggers of the row do not run. An `UPDATE` that writes the
old row counts it, and the later triggers read the old row in `NEW`. A row
that gets to the end of the function without `RETURN` fails the statement
with `2F005`.

`TRUNCATE` fires no trigger, as in PostgreSQL.

A foreign key action, such as `ON DELETE CASCADE` or `ON UPDATE CASCADE`,
fires the triggers of the child table. When such a trigger skips the child
row, PostgreSQL completes the statement and keeps the row without its
parent. tursopg checks the foreign key after the action, and the statement
fails with `23503`. When a trigger of `ON UPDATE CASCADE`, `ON UPDATE SET
NULL` or `ON DELETE SET NULL` returns `OLD`, the child row keeps its old key.
PostgreSQL then checks the key only if the transaction of the statement wrote
the child row, and tursopg refuses the statement with `0A000`.

The errors are those of PostgreSQL: `42P01` for a table that does not exist,
`42809` for a view, a sequence, an index or a materialized view, `42883` for
a function without parameters that does not exist, `42P17` for a function
that does not return `trigger`, `42710` for a name that a trigger of the
table has, `42703` for a name in `UPDATE OF` that no column of the table has
(also a system column, such as `ctid`), and `42701` for a column that
`UPDATE OF` names twice. The errors of a `WHEN` condition are those of
PostgreSQL too, such as `42P17` for `OLD` in an `INSERT` trigger and `42804`
for a condition that is not boolean. Only a role with the `TRIGGER` privilege
on the table creates a trigger on it. These are errors with SQLSTATE `0A000`:

- `AFTER`, `INSTEAD OF`, `FOR EACH STATEMENT` (the default without `FOR
  EACH`), `TRUNCATE`, more than one event, `REFERENCING`,
  `CONSTRAINT TRIGGER` and `OR REPLACE`.
- A `WHEN` condition that reads a system column of `OLD`.
- A trigger on a temporary table.
- A built-in trigger function of PostgreSQL, such as
  `suppress_redundant_updates_trigger()`.

### `DROP TRIGGER` — remove a trigger

```sql
DROP TRIGGER [ IF EXISTS ] name ON table_name [ CASCADE | RESTRICT ]
```

Removes a trigger of `CREATE TRIGGER`. No object depends on a trigger, so
`CASCADE` and `RESTRICT` do the same. Only an owner of the table drops its
triggers. With `IF EXISTS`, a trigger or a table that does not exist is
skipped without the NOTICE of PostgreSQL. `DROP TABLE` drops the triggers of
the table.

### `CREATE EXTENSION` — install an extension

```sql
CREATE EXTENSION [ IF NOT EXISTS ] name [ WITH ] [ SCHEMA schema ] [ VERSION version ] [ CASCADE ]
```

Installs an extension that this build has: `pgcrypto` and `uuid-ossp`. `pg_available_extensions()`
lists them. The functions of an extension are not in `pg_proc`, and a call of one fails with
`42883`, until `CREATE EXTENSION` makes them in the schema that the statement names, or else in
the first schema of the search path. `pg_extension` lists the installed extensions, and the
functions that an extension made have a `pg_depend` row of type `e` that names it.

```sql
CREATE EXTENSION IF NOT EXISTS pgcrypto;
SELECT gen_random_bytes(8);
```

- `pgcrypto` makes `gen_random_bytes` and `gen_random_uuid`. `uuid-ossp` makes `uuid_nil`,
  `uuid_ns_dns`, `uuid_ns_url`, `uuid_ns_oid`, `uuid_ns_x500` and `uuid_generate_v4`. The other
  functions of these extensions are not made.
- An extension that this build does not have fails with `0A000`, `extension "x" is not
  available`.
- Only the default version installs. A version that PostgreSQL installs and this build does not,
  such as `pgcrypto` 1.3, fails with `0A000`. A version that PostgreSQL does not install fails with
  `22023`. A name or a version that PostgreSQL refuses as invalid fails with `22023` and its detail.
- Only a superuser installs an extension. PostgreSQL also lets a role with CREATE on the database
  install a trusted extension.
- `DROP SCHEMA` fails for a schema that has an extension, unless it has `CASCADE`. `DROP
  FUNCTION` fails for a function of an extension, and `CREATE OR REPLACE FUNCTION` fails with
  `0A000` for one.
- A `CHECK` or `DEFAULT` of a domain that calls a function of an extension without the schema of
  the function fails with `0A000`, because tursodb stores the text of a domain check. Write
  `public.uuid_nil()`. A table, a generated column, an index and a policy keep the schema. A
  default of a table fails the same way when an SQL function that it calls has a body with such
  a call.
- `COMMENT ON EXTENSION name IS 'text'` sets the comment of an installed extension, as `pg_dump`
  writes it. `COMMENT ON EXTENSION plpgsql` fails with `0A000`.

### `DROP EXTENSION` — remove an extension

```sql
DROP EXTENSION [ IF EXISTS ] name [, ...] [ CASCADE | RESTRICT ]
```

Removes the extension and the functions that it made. It fails with `2BP01` when a stored default
or `CHECK` calls one of the functions, and the message names that object. `CASCADE` is accepted
when nothing depends on the extension, and fails with `0A000` when something does: PostgreSQL
drops the dependent default or `CHECK`, and tursodb does not. A default or `CHECK` that calls an
SQL function whose body calls a function of the extension fails with `0A000` with or without
`CASCADE`, where PostgreSQL drops the extension. `DROP EXTENSION plpgsql` fails with
`0A000`. `DROP SCHEMA ... CASCADE` drops the extensions of the schema.

### `CREATE ROLE` — create a role

**Synopsis:**

```sql
CREATE ROLE name [ [ WITH ] option [ ... ] ]

where option can be:

      BYPASSRLS | NOBYPASSRLS
    | INHERIT | NOINHERIT
    | NOLOGIN
```

**Description:**

`CREATE ROLE` adds a new role to the database. A new role is not a superuser
and cannot log in. Roles are listed in the `pg_roles` catalog.

**Parameters:**

- `name`: The name of the new role. Unquoted names are converted to lowercase,
  and quoted names keep their case. Names that start with `pg_` are reserved
  and cannot be used.
- `BYPASSRLS`, `NOBYPASSRLS`: Whether row-level security limits the role. A
  role with `BYPASSRLS` reads and writes every row of a table with row-level
  security, but still needs privileges on the table. The default is
  `NOBYPASSRLS`.
- `INHERIT`, `NOINHERIT`: Whether the role uses the privileges of the roles it
  is a member of without `SET ROLE`. The default is `INHERIT`. As in
  PostgreSQL, `GRANT role_name TO` this role stores the value with the
  membership, in `pg_auth_members.inherit_option`, and the membership keeps
  it. `pg_roles.rolinherit` shows the value. A role with `NOINHERIT` may
  still `SET ROLE` to the roles it is a member of.
- `NOLOGIN`: The role cannot log in. This is the default, and the only choice:
  `LOGIN` is not supported.

**Notes:**

The database always has one superuser role named `postgres`.

In PostgreSQL, roles belong to the whole server, and every database on it
sees the same roles. In Turso, a database is one file, and its roles belong
to that file alone: a role created in one database does not exist in
another, and copying the file copies its roles.

`CREATE ROLE` works inside a transaction. If the transaction is rolled back,
the role is not created.

Other options, such as `LOGIN`, `PASSWORD`, or `SUPERUSER`, are not supported
yet. Giving an option twice is an error.

**Examples:**

Create a role:

```sql
CREATE ROLE jonathan;
```

List roles:

```sql
SELECT rolname FROM pg_roles;
```

```
 rolname
----------
 postgres
 jonathan
(2 rows)
```

### `DROP ROLE` — remove a role

**Synopsis:**

```sql
DROP ROLE [ IF EXISTS ] name [, ...]
```

**Description:**

`DROP ROLE` removes the roles from the database, together with their
memberships: those that make the role a member of other roles, and those
that make other roles members of it. `DROP USER` and `DROP GROUP` are the
same statement. A role named twice is dropped once.

**Parameters:**

- `IF EXISTS`: A role that does not exist is skipped instead of failing the
  statement. PostgreSQL also prints a NOTICE, which Turso does not.
- `name`: The name of a role. Role names are case-sensitive.

**Notes:**

Only a superuser may drop roles. Any other role gets `permission denied to
drop role` (SQLSTATE 42501), even with `IF EXISTS`.

The statement fails, and drops none of its roles, when a role:

- does not exist, without `IF EXISTS` (SQLSTATE 42704);
- is written as `CURRENT_USER`, `CURRENT_ROLE`, `SESSION_USER` or `PUBLIC`
  (SQLSTATE 22023);
- is the current role or the role the session logged in as (SQLSTATE 55006);
- is `postgres` or one of PostgreSQL's predefined roles, such as
  `pg_database_owner` or `pg_monitor`, which the database needs (SQLSTATE
  2BP01). This is so even with `IF EXISTS`;
- owns a table, view, materialized view or sequence, has privileges on one
  or on a schema, or is a role of a row-level security policy (SQLSTATE
  2BP01). A policy
  that also names `PUBLIC` applies to `PUBLIC` alone, as in PostgreSQL, so
  its other roles may be dropped. The DETAIL of the error lists these
  objects. PostgreSQL lists them in the order it recorded them; Turso lists
  them in the order they were created. A table named like a `pg_catalog`
  relation, such as `public.pg_roles`, is listed without its schema;
  PostgreSQL adds the schema.

PostgreSQL lets a superuser drop a role that another session is logged in
as, and so does Turso: that session keeps running, without the privileges
of the dropped role.

`DROP OWNED` and `REASSIGN OWNED` are not supported, so the objects of a
role are dropped or given to another role one at a time, with `DROP` and
`ALTER ... OWNER TO`, and its privileges are taken away with `REVOKE`.

**Examples:**

```sql
CREATE ROLE temp_role;
DROP ROLE temp_role;
DROP ROLE IF EXISTS temp_role;
```

### `GRANT` — give roles privileges on tables and schemas

**Synopsis:**

```sql
GRANT { { SELECT | INSERT | UPDATE | DELETE | TRUNCATE | REFERENCES | TRIGGER | MAINTAIN }
        [, ...] | ALL [ PRIVILEGES ] }
    ON { [ TABLE ] table_name [, ...] | ALL TABLES IN SCHEMA schema_name [, ...] }
    TO role_specification [, ...]

GRANT { { USAGE | SELECT | UPDATE } [, ...] | ALL [ PRIVILEGES ] }
    ON { SEQUENCE sequence_name [, ...] | ALL SEQUENCES IN SCHEMA schema_name [, ...] }
    TO role_specification [, ...]

GRANT { { USAGE | CREATE } [, ...] | ALL [ PRIVILEGES ] }
    ON SCHEMA schema_name [, ...]
    TO role_specification [, ...]

where role_specification is:
    role_name | PUBLIC | CURRENT_ROLE | CURRENT_USER | SESSION_USER
```

**Description:**

`GRANT` gives roles privileges on tables and sequences. `GRANT SELECT`
lets roles read tables. A role that is not a superuser reads
a table or materialized view only when it owns it or `SELECT` on it
was granted to it or to `PUBLIC`, and an owner that revoked `SELECT` from
itself with `REVOKE` no longer reads it; otherwise reading it, directly or through
a join, subquery or CTE, fails with `permission denied for table` (SQLSTATE
42501). No statement can name the engine's own tables, which have no row in
`pg_class`: the `__turso_internal_*` tables, which hold catalogs such as the
roles and the privileges of each table, the schema table `sqlite_schema`, and
the counter that gives the oids. A statement that names one fails for every
role with `relation "..." does not exist` (SQLSTATE 42P01), as PostgreSQL
answers for a relation that it does not have.
Roles read the catalogs through `pg_class`, `pg_roles` and the other
`pg_catalog` views. Every role reads `pg_description`, and no statement of a
user writes it. `COMMENT ON` writes it for the owner of the object.

The privileges are stored in the database file, in the table's access
control list, which `pg_class.relacl` shows in PostgreSQL's form: after
`GRANT SELECT ON accounts TO reader` by the owner `postgres`, it reads
`{postgres=arwdDxtm/postgres,reader=r/postgres}`. The list is `NULL` until
the first `GRANT` or `REVOKE`, when the owner has every privilege and nobody
else has any, as in PostgreSQL.

**Parameters:**

- `table_name`: The name of an existing table, view, materialized view or
  sequence, optionally qualified with its schema. Catalog tables such as
  `pg_catalog.pg_class` can be named too.
- `sequence_name`: The name of an existing sequence, optionally qualified
  with its schema. A relation that is not a sequence fails with `is not a
  sequence` (SQLSTATE 42809).
- `schema_name`: The name of an existing schema. `ALL TABLES IN SCHEMA` names
  every table in it, and `ALL SEQUENCES IN SCHEMA` every sequence. `ON
  SCHEMA` names the schema itself.
- `ALL [ PRIVILEGES ]`: Every privilege of the object's kind: `arwdDxtm`
  for a table, `rwU` (`SELECT`, `UPDATE`, `USAGE`) for a sequence, and `UC`
  (`USAGE`, `CREATE`) for a schema. As in PostgreSQL, a privilege that a
  sequence does not have, such as `INSERT`, is left out when it is granted
  on one.
- `role_name`: The name of an existing role.

**Notes:**

`GRANT` fails if a table, schema or role does not exist, if a name is an
index, or if a name refers to another database, with the same errors as
PostgreSQL. The tables are checked before the roles. A privilege that tables
do not have, `USAGE`, fails with `invalid privilege type` (SQLSTATE 0LP01)
on a table, though `GRANT USAGE ON s`, without `SEQUENCE`, works for a
sequence `s`, as in PostgreSQL. A privilege that sequences do not have, such
as `INSERT`, fails the same way with `SEQUENCE`.

As in PostgreSQL, the table's owner may grant, and a superuser grants as the
owner, so the owner is the grantor in the list either way. Any other role
gets `permission denied for table` (SQLSTATE 42501), unless the list gives
it a privilege on the table, when the statement succeeds and stores
nothing, as in PostgreSQL, which warns. `ALL TABLES IN SCHEMA` grants
on the tables, views and materialized views of the schema, not on its
sequences, and `ALL SEQUENCES IN SCHEMA` only on its sequences. A catalog view such as `pg_catalog.pg_class` can be named, but
nothing is stored for it, since every role reads it already. `GRANT` on one
of the engine's own tables, such as `pg_catalog.__turso_internal_authid`,
fails as not supported (SQLSTATE 0A000). `ALTER ... OWNER TO` puts the new owner in the
new owner's place in the list, and a rename keeps it.

`SELECT`, `INSERT`, `UPDATE` and `DELETE` let a role read and write the
table, as in PostgreSQL. A statement that reads the table's columns also
needs `SELECT`: an `UPDATE` or `DELETE` with a `WHERE` that reads them or a
`SET` that reads them, `RETURNING` that returns them, and `INSERT ... ON
CONFLICT` with a conflict target or `DO UPDATE`. `INSERT ... ON CONFLICT DO
UPDATE` also needs `UPDATE`. A subquery in these places needs `SELECT` only
when it reads a column of the table that is written, as in PostgreSQL.
Foreign-key checks and
actions need no privileges on the other table. `TRUNCATE` needs the
`TRUNCATE` privilege, not `DELETE`, as in PostgreSQL. The `TRIGGER`
privilege lets a role create a trigger on the table. The `REFERENCES` and
`MAINTAIN` privileges are stored but let a role do nothing yet. On a sequence, `nextval` needs `USAGE`
or `UPDATE`, `setval` needs `UPDATE`, and `currval` needs `SELECT` or
`USAGE`, as in PostgreSQL, so a role that inserts into a table with a
`serial` column needs `USAGE` on the column's sequence too, also when the
column is the primary key.
`pg_sequences.last_value` is null for a role with neither `SELECT` nor
`USAGE` on the sequence. On a table with row-level security, the table's
policies also limit what a role that does not own it writes, as described
under `CREATE POLICY`. As in PostgreSQL, row-level security
does not apply to `TRUNCATE`, which removes every row. A constraint error
shows the values of the row or key (`Failing row contains ...`, `Key ...
already exists`) only to a role with `SELECT` on the table; PostgreSQL also
shows the values that the statement itself gave.
`WITH GRANT OPTION`, `GRANTED BY`, and `GRANT` on other kinds of
objects fail as not supported (SQLSTATE 0A000), so that a script never
believes it changed what a role may do when it did not. `REVOKE` takes
privileges away again. A role also has the privileges of the roles it
inherits from (see `GRANT` of roles), and a role with the owner's privileges
grants as the owner.

As in PostgreSQL, a statement checks the privileges on the tables it reads
and writes each time it starts to run, not when it is prepared. So a
statement that also has another error, such as a column that does not exist,
reports that error and not the missing privilege, and a role without the
privileges can `PREPARE` the statement, and `EXECUTE` fails. When a role lacks
privileges on several tables, the error names the table that the statement
writes first, then the tables of a query before the tables of the queries
inside it. PostgreSQL orders the tables of subqueries in `WHERE` and in the
select list by rules of its planner, so for those the error can name another
of the tables. An error that PostgreSQL finds before it runs the statement
and tursopg finds only while it runs it, such as a text value that is not a
number or a division of constants by zero, comes after the missing privilege
and not before it.

`GRANT SELECT (id, title) ON posts TO role` gives a privilege on single
columns of a table. The privileges that a column can have are `SELECT`,
`INSERT`, `UPDATE` and `REFERENCES`; another one fails with `invalid
privilege type ... for column` (SQLSTATE 0LP01). The privileges of a column
are stored in a list of the column, which `pg_attribute.attacl` shows, and
`information_schema.column_privileges` lists them together with the
privileges on the table. As in PostgreSQL, a statement may use a column when
its role has the privilege on the table or on that column:

- `SELECT`, `COPY`, `WHERE` and `RETURNING` need `SELECT` on each column
  that they read. `SELECT *` fails when one column is not allowed. A
  statement that reads no column, such as `SELECT count(*) FROM posts`, needs
  `SELECT` on one column.
- `INSERT` and `UPDATE` need the privilege on each column that they give a
  value to, also when the value is `DEFAULT`. `INSERT ... DEFAULT VALUES`
  needs `INSERT` on one column.
- `ON CONFLICT` needs `SELECT` on each column that its conflict target names
  and that `DO UPDATE` reads, from the row that conflicts or from `excluded`,
  and `UPDATE` on each column that `DO UPDATE` sets.
- A foreign key needs `REFERENCES` on each column that it refers to.
- `DELETE` and `TRUNCATE` have no privilege on columns.

A statement that the role may not run fails with `permission denied for
table` (SQLSTATE 42501). A `REVOKE` on the table takes the same privileges
away from each column too, and `ALTER TABLE ... RENAME COLUMN` and `DROP
COLUMN` keep the lists in step. A role that the list of a column names
cannot be dropped. A policy of row-level security may read a column that the
role may not. A statement checks the privileges on columns each time it starts
to run, like the privileges on tables.

`GRANT` or `REVOKE` of a privilege on a column of a sequence, which
PostgreSQL runs, fails as not supported (SQLSTATE 0A000). When a write breaks
a constraint, the error shows the values of the row or the key only to a role
with `SELECT` on the table. PostgreSQL also shows the values of the columns
that the role has `SELECT` on.

Each row of a table has a row id of type `bigint`, which a statement reads as
`__turso_rowid`. PostgreSQL does not have this name. The row id names the row
in predicates and in `RETURNING`, also in a table without a primary key:

```sql
CREATE TABLE t (a int);
INSERT INTO t VALUES (1), (1);
DELETE FROM t WHERE __turso_rowid = 2 RETURNING __turso_rowid, a;   -- 2 | 1
```

A search by row id finds the row directly, as a search by primary key does.
Examples: `__turso_rowid = $1`, `__turso_rowid IN (SELECT ..)`, and a join on
`t.__turso_rowid`. Only `__turso_rowid = ANY ($1)` reads the whole table. For
an array, use `__turso_rowid IN (SELECT unnest($1::bigint[]))`.

- `SELECT *` and the catalogs do not show the row id.
- A statement cannot write it, and no column can have its name (0A000).
- A CHECK constraint, an index and a policy cannot read it.
- When FROM has more than one item, write the table: `t.__turso_rowid`. A
  subquery writes the table too when it reads the row id of an outer query.
- `ON CONFLICT (__turso_rowid)` works. It finds a conflict only in a table
  whose primary key is the row id, as described below.
- `USING (__turso_rowid)` fails with 42703. Use `ON a.__turso_rowid = ..`.
- In `p JOIN (y JOIN (q JOIN z ON ..) ON ..) ON ..`, `q.__turso_rowid` fails
  with 42703. With one pair of parentheses it works.
- No privilege on a column covers it, so a statement that reads it needs
  `SELECT` on the table.

In a table with a primary key of one `smallint`, `integer` or `bigint` column,
the row id is the key, so an `UPDATE` of the key changes it. After such an
`UPDATE`, use the row id that `RETURNING` gives. The old row id can name
another row later:

```sql
CREATE TABLE s (id int PRIMARY KEY, v text);
INSERT INTO s VALUES (1, 'first') RETURNING __turso_rowid;   -- 1
UPDATE s SET id = 11 WHERE id = 1 RETURNING __turso_rowid;   -- 11
INSERT INTO s VALUES (1, 'second');
SELECT v FROM s WHERE __turso_rowid = 1;                     -- second
```

In a table without such a key, an `UPDATE` keeps the row id, and a new row does
not get the row id of a deleted row.

The system columns of PostgreSQL, such as `ctid` and `xmin`, do not exist.

`GRANT ... ON SCHEMA` gives roles privileges on schemas. The privileges are
stored in the schema's access control list, which `pg_namespace.nspacl`
shows: after `GRANT USAGE ON SCHEMA auth TO PUBLIC` by `postgres`, it reads
`{postgres=UC/postgres,=U/postgres}`. The list is `NULL` while the schema
has the default privileges: its owner has `USAGE` and `CREATE`, and no other
role has any. A schema that `CREATE SCHEMA` makes belongs to `postgres`. As
in PostgreSQL 15 and later, `public` belongs to `pg_database_owner`, whose
member is the owner of the database, `postgres`, and `PUBLIC` has `USAGE` on
it but not `CREATE`: its list is
`{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner}`. A privilege
other than `USAGE` and `CREATE`, such as `SELECT`, fails with `invalid
privilege type` (SQLSTATE 0LP01), and so do column privileges. As for a
table, the schema's owner, or a role with its privileges, grants as the
owner, a superuser too, and any other role gets `permission denied for
schema` (SQLSTATE 42501) unless the list gives it a privilege on the
schema, when the statement changes nothing. `GRANT` on `pg_catalog`,
`information_schema` or `pg_toast` fails as not supported (SQLSTATE 0A000).
A role that a schema's list names cannot be dropped.

As in PostgreSQL, a role that is not a superuser needs `USAGE` on a schema to
look up an object in it: a table, sequence, function or type. A name
that the statement qualifies with a schema without `USAGE` fails with
`permission denied for schema` (SQLSTATE 42501). A name without a schema is
not looked up in such a schema, and `current_schema()` and
`current_schemas()` leave it out. `has_schema_privilege([role,] schema,
privilege)` reports whether a role has `USAGE` or `CREATE` on a schema, as in
PostgreSQL. The owner of a schema has no privilege that
the list does not give it, so an owner that revokes `USAGE` from itself loses
it. A column default, a `CHECK` constraint and a policy keep the objects that
they name, so a statement that uses them needs no `USAGE` on the schemas of
those objects.

A role that is not a superuser needs `CREATE` on a schema to create an
object in it, also without `USAGE`, or to rename an object of the schema or
index one of its tables. Without it, the statement fails with `permission
denied for schema` (SQLSTATE 42501). The statement still needs `USAGE` on the
schemas of the objects that it names, such as the table that a foreign key
references or a function that a column default calls. As in PostgreSQL, the
check of what the statement creates or alters comes first: `CREATE TABLE
public.t (m auth.mood)` by a role without `CREATE` on `public` fails for
`public`, also when the role has no `USAGE` on `auth`, and `ALTER TABLE` of a
table that the role does not own fails with `must be owner of table`.

**Examples:**

```sql
CREATE ROLE reader;
CREATE TABLE accounts (id int);
GRANT SELECT ON accounts TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO PUBLIC;
GRANT USAGE ON SCHEMA auth TO PUBLIC;
```

### `REVOKE` — take privileges on tables and schemas away from roles

**Synopsis:**

```sql
REVOKE { { SELECT | INSERT | UPDATE | DELETE | TRUNCATE | REFERENCES | TRIGGER | MAINTAIN }
        [, ...] | ALL [ PRIVILEGES ] }
    ON { [ TABLE ] table_name [, ...] | ALL TABLES IN SCHEMA schema_name [, ...] }
    FROM role_specification [, ...]
    [ CASCADE | RESTRICT ]

REVOKE { { USAGE | SELECT | UPDATE } [, ...] | ALL [ PRIVILEGES ] }
    ON { SEQUENCE sequence_name [, ...] | ALL SEQUENCES IN SCHEMA schema_name [, ...] }
    FROM role_specification [, ...]
    [ CASCADE | RESTRICT ]

REVOKE { { USAGE | CREATE } [, ...] | ALL [ PRIVILEGES ] }
    ON SCHEMA schema_name [, ...]
    FROM role_specification [, ...]
    [ CASCADE | RESTRICT ]

where role_specification is:
    role_name | PUBLIC | CURRENT_ROLE | CURRENT_USER | SESSION_USER
```

**Description:**

`REVOKE` takes privileges that `GRANT` gave away from roles. It names the
same tables, sequences, schemas and roles as `GRANT`, with the same errors,
and changes the same access control list, which `pg_class.relacl` shows for
a relation and `pg_namespace.nspacl` for a schema. As in PostgreSQL:

- Privileges that a role was never given are left alone, without an error.
- An entry left without privileges is dropped from the list, so revoking
  every privilege from the owner leaves the list empty, `{}`.
- A relation whose list is `NULL` first gets the default list, in which
  the owner has every privilege, so the list is no longer `NULL` even when
  nothing was taken away. A statement that names no privilege of the
  relation, such as `REVOKE INSERT ON s` on a sequence `s`, leaves the list
  as it is.
- Revoking from `PUBLIC` takes away only what was granted to `PUBLIC`; a
  role keeps what was granted to it by name, and the other way round.
- The owner may revoke privileges from itself, and then is refused what
  they allowed, such as reading the table, until it grants them again.
- `CASCADE` and `RESTRICT` revoke the same, because no privilege depends on
  another when `WITH GRANT OPTION` is not supported.

Statements prepared before the `REVOKE` are checked against the new list
when they run. A transaction that is already open on another connection
keeps the old list until it ends, as it does after `GRANT`; PostgreSQL
applies the change to its next statement.

**Notes:**

As with `GRANT`, the table's owner may revoke, and a superuser revokes as
the owner, so only the entries that the owner gave change. Any other role
gets `permission denied for table` (SQLSTATE 42501), unless the list gives
it a privilege on the table, when the statement succeeds and changes
nothing, as in PostgreSQL, which warns. `REVOKE SELECT (id) ON posts FROM
role` takes a privilege on single columns away, as described under `GRANT`.
`REVOKE GRANT OPTION FOR`, `GRANTED
BY` and `REVOKE` on other kinds of objects fail as not
supported (SQLSTATE 0A000). So does
`REVOKE` on a catalog view such as `pg_catalog.pg_roles` or
`information_schema.schemata`, and `ON ALL TABLES IN SCHEMA` `pg_catalog` or
`information_schema`: every role reads the catalog views, and they have no
list that a `REVOKE` could change.

**Examples:**

```sql
REVOKE INSERT, UPDATE ON accounts FROM reader;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE USAGE ON SEQUENCE accounts_id_seq FROM reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
```

### `GRANT` and `REVOKE` of roles — make roles members of other roles

**Synopsis:**

```sql
GRANT role_name [, ...] TO role_specification [, ...]
REVOKE role_name [, ...] FROM role_specification [, ...] [ RESTRICT ]

where role_specification can be:

      role_name
    | CURRENT_ROLE
    | CURRENT_USER
    | SESSION_USER
```

**Description:**

`GRANT role_name TO member` makes `member` a member of `role_name`, and
`REVOKE role_name FROM member` takes the membership away. As in PostgreSQL:

- A member may `SET ROLE` to the roles it is a member of, directly or
  through other roles, whether it has `INHERIT` or `NOINHERIT`.
- A member with `INHERIT` has the privileges of the roles it is a member of,
  and of the roles those are members of, through members that have
  `INHERIT` too. It uses their privileges on tables and sequences, acts as
  the owner of the relations they own, and the row-level security policies
  for them apply to it. A member with `NOINHERIT` uses them only after `SET
  ROLE`. Whether a membership inherits privileges is taken from the
  member's `INHERIT` attribute when the membership is granted.
- Being a member of the `postgres` role gives its privileges, but does not
  make a role a superuser.

A member of `pg_read_all_data` has `SELECT` on every relation and `USAGE`
on every schema. A member of `pg_write_all_data` has `INSERT`, `UPDATE` and
`DELETE` on every relation and `USAGE` on every schema. Row-level security
still applies to them.

`pg_auth_members` shows the memberships, with `postgres` as the grantor.
Memberships are stored in the database file and survive reopening it.

**Parameters:**

- `role_name`: An existing role. `pg_database_owner` cannot have members
  (SQLSTATE 0A000). Of PostgreSQL's other predefined roles, only
  `pg_read_all_data` and `pg_write_all_data` can be granted. A grant of
  another one, such as `pg_monitor`, fails with SQLSTATE 0A000, because
  Turso cannot give a member what the role gives in PostgreSQL. A `REVOKE`
  of it is accepted.
- `role_specification`: An existing role, or `CURRENT_ROLE`/`CURRENT_USER`
  for the role the session runs as now, or `SESSION_USER` for the role the
  session logged in as. `pg_database_owner` cannot be a member of a role
  (SQLSTATE 0A000).

**Notes:**

Only a superuser may grant or revoke role membership; another role gets
`permission denied to grant role "name"` (SQLSTATE 42501). PostgreSQL also
lets roles with the `ADMIN` option or `CREATEROLE` do it. A role that does
not exist, `PUBLIC` included, fails with SQLSTATE 42704. Granting a
membership that exists does nothing, as does revoking one that does not
exist; PostgreSQL prints a NOTICE or a WARNING. A grant that would make a
role a member of itself, directly or through other roles, fails with `role
"a" is a member of role "b"` (SQLSTATE 0LP01), and the statement grants
none of its memberships.

`WITH ADMIN OPTION`, `WITH INHERIT`, `WITH SET`, `ADMIN OPTION FOR`,
`INHERIT OPTION FOR`, `SET OPTION FOR`, `GRANTED BY` and `CASCADE` fail as
not supported (SQLSTATE 0A000). `DROP ROLE` removes a role's memberships
with the role.

**Examples:**

A login role that has no privileges of its own and switches to the role
each task needs:

```sql
CREATE ROLE guest NOINHERIT;
CREATE ROLE reader NOINHERIT;
CREATE ROLE app_login NOINHERIT;
GRANT guest, reader TO app_login;
```

A session that logged in as `app_login` may then run `SET ROLE reader`, and
the policies `TO reader` decide what it reads.

### `SET ROLE` — set the current role

**Synopsis:**

```sql
SET [ SESSION | LOCAL ] ROLE role_name
SET [ SESSION | LOCAL ] ROLE NONE
RESET ROLE
```

**Description:**

`SET ROLE` makes `role_name` the current role of the session. Statements are
then checked against that role. `current_user` and `current_role` return it,
and `session_user` keeps returning the role that the session logged in as.

`SET ROLE NONE` and `RESET ROLE` make the session's login role the current
role again.

The current role is the `role` setting, so it follows the same rules as other
settings. `SET LOCAL ROLE` lasts until the end of the transaction. A role set
in a transaction that rolls back, or after a savepoint that is rolled back to,
is undone. `SHOW role` and `current_setting('role')` return the role, or
`none` when no role was set, and `set_config('role', ...)` sets it. `RESET ALL`
keeps the role, and `DISCARD ALL` resets it.

**Parameters:**

- `role_name`: The name of an existing role. A superuser session may switch to
  any role, including roles that cannot log in. Other sessions may switch to
  their own login role and to the roles that their login role is a member
  of, directly or through other roles (see `GRANT` of roles).

**Notes:**

Ownership is supported (see `ALTER TABLE ... OWNER TO`), and `GRANT` and
`REVOKE` on tables (see `GRANT` and `REVOKE`). A role that is not a superuser may read and write the
tables it owns or was granted privileges on, and it may alter and drop the
relations it owns, except that renaming a relation or creating an index on
it also needs CREATE on the schema; it may call `nextval` and `setval` on the
sequences it owns or was granted privileges on; with CREATE on a schema, it
may create tables, sequences, indexes and functions there, which it
then owns; it cannot create types, domains or roles, or `COPY FROM` a file.
A role with `INHERIT` may also do all of this with what the roles it is a
member of own or were granted. A type or a domain keeps no owner, so creating
one as a role that is not a superuser fails as not supported (SQLSTATE
0A000). Catalog tables and sequences read as tables are not checked.

**Examples:**

Switch to a role and back:

```sql
CREATE TABLE accounts (id int);
CREATE ROLE jonathan;
SET ROLE jonathan;
SELECT current_user, session_user;
```

```
 current_user | session_user
--------------+--------------
 jonathan     | postgres
(1 row)
```

```sql
DROP TABLE accounts;
```

```
ERROR:  must be owner of table accounts
```

```sql
RESET ROLE;
SELECT current_user;
```

```
 current_user
--------------
 postgres
(1 row)
```

### `ALTER TABLE ... OWNER TO` — change a relation's owner

**Synopsis:**

```sql
ALTER TABLE [ IF EXISTS ] name OWNER TO { role_name | CURRENT_ROLE | CURRENT_USER | SESSION_USER }
ALTER VIEW name OWNER TO role_name
ALTER MATERIALIZED VIEW name OWNER TO role_name
ALTER SEQUENCE name OWNER TO role_name
ALTER INDEX name OWNER TO role_name
```

**Description:**

`OWNER TO` makes `role_name` the owner of the relation. The owner may alter
and drop the relation; every other role that is not a superuser gets
`must be owner of table name` (SQLSTATE `42501`). `pg_class.relowner` stores
the owner, and `pg_get_userbyid(relowner)` returns its name.

A table's indexes and the sequences of its `serial` columns belong to the
table, also after the table or the column is renamed, so they change owner
with it and not on their own. `ALTER SEQUENCE name OWNED BY table.column`
makes any sequence belong to a table the same way, and `OWNED BY NONE` makes
it its own again. Dropping a table leaves the sequences it owned as their
own; PostgreSQL drops them with the table. Otherwise: `ALTER INDEX ...
OWNER TO` changes nothing, as in PostgreSQL, though without the WARNING
PostgreSQL prints, and `ALTER SEQUENCE ... OWNER TO` on a `serial` column's
sequence fails with `cannot change owner of sequence` (SQLSTATE `0A000`)
unless it names the owner the sequence has, which changes nothing.
`ALTER TABLE` accepts every relation kind; the other forms refuse a relation
of another kind, for example `"t" is not a sequence` (SQLSTATE `42809`).

**Parameters:**

- `name`: An existing table, view, materialized view, sequence or index. A
  missing relation is an error (`42P01`), unless `IF EXISTS` was given.
- `role_name`: An existing role (`42704` when there is none), or
  `CURRENT_ROLE`/`CURRENT_USER` for the role the session runs as now, or
  `SESSION_USER` for the role the session logged in as.

**Notes:**

A superuser may give a relation to any role. The relation's owner, or a
role with the owner's privileges, may give it to a role it may `SET ROLE`
to, such as a role it is a member of. As in PostgreSQL, the new owner also
needs `CREATE` on the relation's schema, or else the statement fails with
`permission denied for schema` (SQLSTATE 42501), unless the new owner is a
superuser or already owns the relation.

**Examples:**

```sql
CREATE TABLE accounts (id int);
CREATE ROLE jonathan;
ALTER TABLE accounts OWNER TO jonathan;
SET ROLE jonathan;
DROP TABLE accounts;
```

### `CREATE VIEW` — not supported

`CREATE VIEW` fails with `0A000` in every form: `OR REPLACE`, `TEMP`,
`UNLOGGED`, column lists, `WITH (...)` and `WITH CHECK OPTION`. The hint says
to write the query out where you would use the view. A common table expression
or a subquery in the `FROM` clause does the same job inside one statement.

```sql
WITH active AS (SELECT id FROM users WHERE active)
SELECT count(*) FROM active;
```
