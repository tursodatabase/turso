# Arrays

Turso has arrays as a value type, with the behavior of PostgreSQL arrays. This
page describes what an array is, how the engine keeps and compares it, and where
the code is. The bytes of a stored array are in [STORAGE_FORMAT.md](STORAGE_FORMAT.md).
The SQL that users write is in `docs/sql-reference/functions/array.mdx`.

> **WARNING: arrays are experimental and not stable.**
>
> The syntax, the behavior, and the way arrays are stored in the database file
> can change in any release, without notice and without a migration. A change can
> be silent: after an upgrade, a database that holds arrays can still open and
> return different values, instead of failing with an error. It can also stop
> opening. Turso does not promise that arrays written by one version can be read
> by another. Do not keep data in arrays that you cannot afford to lose or to
> create again.

Both frontends use the same code in `turso_core`, and both read and print arrays
in the PostgreSQL text form.

## What an array is

An array value has:

- **Elements.** Each element is NULL, an integer, a real, a text, a blob, or
  another array.
- **A lower bound.** This is the subscript of the first element. It is 1, as in
  SQL, unless the array was written with other bounds, as in `'[0:2]={a,b,c}'`.
  It can be any 32-bit integer. An array with no elements has no bounds.
- **Dimensions.** A one-dimensional array has elements. An array of more
  dimensions is an array of arrays: each element of the outer array is an array
  of the next dimension. Each dimension has its own lower bound. An array has
  from 1 to 6 dimensions, as in PostgreSQL, and a stored array says how many
  it has. The type of an array does not: `integer[]` and `integer[][]` are the
  same type, as in PostgreSQL.

An array is one value. It is stored as a BLOB in a column and in a register.

## Columns

An array column is declared with the type of its elements and `[]` for each
dimension, such as `integer[]` or `text[][]`. Array columns need a STRICT table.

A column does not check the number of dimensions that its type declares, as in
PostgreSQL. A column of `integer[]` can hold `{{1,2},{3,4}}`, and a column of
`integer[][]` can hold `{1,2}`.

When a value is stored, `ArrayEncode` checks it against the declared element
type, as a STRICT column does. A text such as `'5'` becomes the integer 5 in an
`integer[]`, and a value that cannot take the type is an error. NULL is allowed
at every level. An array may have at most 100,000 elements.

A text that is not the text of an array fails with 22P02, malformed array
literal. The elements of a text are read as text, and the conversion to the
element type decides what an integer or a float is, so `'{007}'` stays `007` in
a `text[]`.

`CREATE TABLE AS` declares the array type of a result column, as PostgreSQL does,
and makes the table STRICT, which array columns need.

Elements compare by their stored form. A type whose values would not compare in
their own order that way is refused as an element type, and the error says so. A
column of `int2vector[]` is refused for this reason.

## Text form

An array is read from and printed as text in the PostgreSQL form:

```text
{1,2,3}                     elements between braces, separated by commas
{a,"b c",NULL}              text with special characters is quoted
[0:2]={10,20,30}            another lower bound, in front of the braces
```

The writer follows `array_out`. It quotes an element that is empty, `NULL`, or
has a comma, a brace, a quote, a backslash or white space, and it escapes only
`"` and `\`.

The text form covers every dimension. `{{1,2},{3,4}}` is an array of two
dimensions, and a text can give the bounds of each dimension in front of its
braces, as in `[1:2][0:1]={{1,2},{3,4}}`. The reader is a port of `array_in` of
PostgreSQL. All the sub-arrays of a level have the same shape. An element can be
quoted, and `\` escapes a character. A space inside an unquoted element stays,
only an unquoted `NULL` is null, and only ASCII white space is skipped. A quote
must cover a whole element, and text after the last brace is refused. A text of
more than 6 dimensions, or with more than 6 bounds in front of its braces, is
refused with 54000, `program_limit_exceeded`, at the seventh `{` or `[`, as
`array_in` does. A text that is malformed before that point is malformed. White space may
come between the bounds. A bound whose upper bound is below its lower bound is
refused with 2202E. An upper bound of 2147483647, or a dimension longer than an
array can be, is refused with 54000.

An array of more than one dimension is printed with each inner array in braces,
`{{1,2},{3,4}}`. The OUTPUT of the element type, such as the one of boolean,
applies to every leaf. A blob in an array of one dimension is an element, as
`bytea[]` needs, and is never taken for an inner array.

An array whose dimensions all start at 1 is printed without bounds. Otherwise
the bounds of every dimension are in front of the braces, one after another, as
`[lower:upper]`, and then `=`, with no space inside the brackets. `[n]` stands
for `[1:n]`. The upper bound must fit the elements. A bound that would make the
last subscript larger than `i32::MAX` is an error.

`ARRAY[1, 2, 3]` builds an array from expressions. When its operands are
arrays, the result has one more dimension than they have. The translator knows
only whether the operands are arrays, from their type, and the instruction
reads their dimensions from the values, so an array that came through a
subquery or a column declared with other dimensions builds the same array. A
NULL operand counts as an empty array. A mix of empty and full arrays, or arrays
of different shapes, is refused with 2202E, and a result of more than 6
dimensions with 54000. `ArrayDecode` turns a stored
array into its text for output, and the dialect decides how a blob element is
written.

## The life of an array value

| Step | What happens |
| -- | -- |
| `INSERT`, `UPDATE`, `CAST(x AS integer[])` | `ArrayEncode` reads the value as a text or a stored array, converts each leaf to the element type, and writes the stored form. It keeps the dimensions and the lower bounds. |
| `SELECT` of an array column | `ArrayDecode` prints the array as text, in a query that sends its rows to the client. A subquery, a CTE, a `UNION` arm, a `VALUES` list and a `CREATE TABLE AS` pass the array value, as the outer query needs. |
| `a[i]`, `a[i:j]`, `a[i] = x` | `ArrayElement`, the function `array_slice` and `ArraySetElement` count subscripts from the lower bound. A slice starts at 1. |
| `array_length`, `array_lower`, `array_upper` | `ArrayLength`, and the scalar functions of the same names, read the bounds of one dimension from `ArrayValue::shape`. |
| `a || b`, `array_append`, `array_cat` | `ArrayConcat` calls the functions in `core/vdbe/array.rs`. |
| An element-wise cast such as `a::bigint[]` | The PostgreSQL frontend plans it, see [Casts](#casts). In the engine a loop in `core/translate/expr/arrays.rs` converts each leaf, an element that is not an array, in the order the array is written, whatever its dimensions. `ArrayLeafCount` and `ArrayLeaf` read the leaves, and `ArraySetLeaves` puts the converted leaves back in the shape of the original array, with its dimensions and its lower bounds. |

## Lower bounds

The rules are those of PostgreSQL:

- A subscript counts from the lower bound, so `a[0]` is the first element of an
  array that starts at 0, and it is NULL for an array that starts at 1.
- A slice has its own subscripts, and it starts at 1.
- `array_position` returns a subscript. `array_lower` and `array_upper` are NULL
  for an empty array.
- `array_append`, `array_cat`, `array_remove` and `||` keep the lower bound of
  the first array. `array_prepend` keeps the lower bound of the array it changes.
  An empty first array takes the lower bound of the other array.
- `array_append` and `||` fail when the last subscript of the result would be
  `i32::MAX` or more, and `array_prepend` fails for an array that starts at
  `i32::MIN`.

## Arrays of more than one dimension

The functions and operators follow PostgreSQL on an array of more than one
dimension. What an operand is comes from its stored dimensions, never from the
bytes of its elements.

- One subscript of an array of more than one dimension is NULL. A chain
  `a[i][j]` is one subscript of the array, so only its last call reads an
  element, and a call that another follows gives the inner array, or NULL for an
  array of one dimension. A parenthesized `(a[i])[j]` is not a chain: it
  subscripts the element `a[i]`, which PostgreSQL refuses unless the element is
  an array. tursopg gives NULL for it. `unnest` and `array_to_string` list the
  leaves.
- `array_cat` and `||` take arrays of N and N-1 dimensions, and refuse arrays
  whose shapes do not fit with 2202E. An operand that is NULL gives the other
  one, and a NULL element is appended. `||` chooses append, prepend or cat from
  the types of its operands, and not from the values. `array_append` and
  `array_prepend` of an array of more than one dimension fail with 22000.
- `= ANY`, `@>`, `<@` and `&&` read every element of every dimension.
  `NULL = ANY(array)` is NULL unless the array is empty, a miss in an array with
  a NULL is NULL, and a NULL never matches in `@>` and `&&`. `= ANY` of a
  constructor of arrays is not an IN list of arrays. `array_position` and
  `array_remove` of an array of more than one dimension fail with 0A000.
- A subscript expression takes at most 6 subscripts, with or without slices:
  more fail with 54000 when the statement is planned, as in PostgreSQL.
- A slice resets the lower bounds of every dimension, and `a[1:2][2:3]` slices
  each of the dimensions it names, up to 6. When any subscript of a chain is a
  slice, every plain `[n]` of the chain is `[1:n]`, so `a[2][2:2]` and
  `a[1:2][2]` are slices. A dimension the array does not have, or a range with no
  element, gives an empty array.
- `array_length`, `array_lower` and `array_upper` read the bounds of a dimension
  from the dimensions the array stores, and a dimension the array does not have
  is NULL. `cardinality` counts the leaves of the value.
- A subscript has the type of the element, whatever the dimensions of the array
  are declared to be, as in PostgreSQL, whose array types have no dimensions. A
  column declared `integer[][]` that holds `{1,2}` gives an integer for `a[1]`.

## Casts

The PostgreSQL frontend casts an array as PostgreSQL does. `pg_cast` has no row
for an array, so a cast follows the cast between the element types, in the same
context, element by element, and keeps the dimensions, the lower bounds and the
NULL elements. An array cast to a string type is written with `array_out`, a
string cast to an array is read with `array_in` and the input of the element
type, and any other pair has no cast: 42846, or 42804 in an assignment. The
type modifier of the target, such as the length of `varchar(3)[]`, applies to
each element. An array of an enum applies the OUTPUT of the enum to each element
in an assignment, as in a CAST. The code is `postgres/frontend/cast_planning/`.

## Comparison, ordering and hashing

Arrays compare their elements in every dimension, then the number of
dimensions, the length of each dimension, and the lower bounds, as `array_cmp`
of PostgreSQL does. A NULL element is greater than every other
element and equal to another NULL. Two arrays with the same elements and
different lower bounds are different values.

The code is `TypeOrdering` in `core/type_ordering.rs`. An array column has the
order `Array` or `TextArray`, depending on whether its elements are texts. The
order decides `=`, `<`, `ORDER BY`, `DISTINCT`, `GROUP BY`, hash joins and the
keys of an index. A hash of an array has the same elements, length and lower
bound as its comparison, so values that compare equal have equal hashes.

A text that is compared with an array is read as an array first. `TextArray`
reads an unquoted `1.0` as a text, and `Array` reads it as a number.

## int2vector and oidvector

`int2vector` and `oidvector` are the types of the key columns of the PostgreSQL
catalogs, such as `pg_index.indkey`. Their first subscript is 0. The PostgreSQL
frontend registers them in `postgres/frontend/pg_type/vector.rs`.

- A value is stored as an array whose lower bound is 0. So `indkey[0]` is the
  first column and `indkey::int2[]` prints `[0:1]={1,2}`.
- The text of a vector is its numbers separated by spaces, such as `1 2`.
- A vector declares that its values are arrays of an element type, `smallint` or
  `oid`. `||` and the array functions take a vector as an array of that type.
- The order of an `int2vector` is `StoredArray`: elements first, as for an
  array. The order of an `oidvector` is `StoredVector`: its length first, as
  `btoidvectorcmp` compares it. Both orders leave a text operand to the type, so
  a string literal compared with a vector is read with the input of the vector.

## Known gaps

- A type name with more than 7 `[]` is refused with 0A000, where PostgreSQL ignores
  the number of `[]` of a type. A column keeps its declared dimensions in three
  bits.
- `array_dims` is missing, and so are `cardinality` and `unnest` in a select
  list.
- An array of vectors, such as `int2vector[]`, is refused. `ARRAY[v]` of a
  vector prints the stored bytes of the vector.
- Array operators and functions take any two arrays. PostgreSQL also refuses
  arrays of element types that do not match.

## Code

| What | Where |
| -- | -- |
| Stored form | `core/vdbe/array_value.rs` |
| Text form | `core/types/array_text.rs` |
| Element access, functions | `core/vdbe/array.rs` |
| `ArrayEncode`, `ArrayDecode` and the other instructions | `core/vdbe/execute.rs`, `core/vdbe/insn.rs` |
| Translation of `ARRAY[]`, subscripts and element loops | `core/translate/expr/arrays.rs` |
| Ordering and hashing | `core/type_ordering.rs` |
| Element types of a column | `Schema::check_array_element_type` in `core/schema.rs` |
| `int2vector` and `oidvector` | `postgres/frontend/pg_type/vector.rs` |
| Tests | `sqlite/conformance/turso-sqltests/array*.sqltest`, `postgres/conformance/pg-sqltests/types/array-bounds.sqltest`, `postgres/conformance/pg-sqltests/types/int2vector.sqltest` |
