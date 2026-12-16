# Array Storage Format

An array value is a BLOB. This page describes the bytes of that BLOB, how a
reader finds out what it holds, and the rules a writer follows. The code is in
`core/vdbe/array_value.rs`.

> **WARNING: arrays are experimental and not stable.**
>
> The syntax, the behavior, and the way arrays are stored in the database file
> can change in any release, without notice and without a migration. A change can
> be silent: after an upgrade, a database that holds arrays can still open and
> return different values, instead of failing with an error. It can also stop
> opening. Turso does not promise that arrays written by one version can be read
> by another. Do not keep data in arrays that you cannot afford to lose or to
> create again.

This page describes the format as it is now. It is not a promise.

## Plain array

An array of one dimension whose first element has subscript 1 is an ordinary
[SQLite record](https://www.sqlite.org/fileformat.html#record_format). The
record has one column for each element:

```text
┌──────────────────┬─────────────────────────┬───────────────────────────┐
│ header size      │ serial types            │ element values            │
│ varint           │ one varint per element  │ the bodies, in order      │
└──────────────────┴─────────────────────────┴───────────────────────────┘
```

- The header size is the number of bytes of the header, including the bytes of
  the header size itself.
- An element is NULL, an integer, a real, a text or a blob, each with the
  serial type that SQLite gives it. An integer takes the smallest width that
  holds it, and 0 and 1 take no body bytes.
- An element that is an array is a BLOB element. It holds the stored form of
  that array, as [Nested arrays](#nested-arrays) say.
- An array with no elements is the record with no columns: the single byte
  `01`.

Examples, as hexadecimal:

| Array | Bytes |
| -- | -- |
| `{10,20,30}` | `04 01 01 01 0A 14 1E` |
| `{1,NULL}` | `03 09 00` |
| `{a,"b c"}` | `03 0F 13 61 62 20 63` |
| `{}` | `01` |

In `{10,20,30}`, `04` is the header size. The three `01` are the serial types of
three 1-byte integers, and `0A 14 1E` are the integers 10, 20 and 30.

A reader that knows nothing of lower bounds reads exactly these bytes. Nothing
about a plain array changed when lower bounds were added.

## Array with a frame

An array of more than one dimension, and an array of one dimension whose first
element has a subscript other than 1, has a frame of 9 bytes in front of the
record:

```text
┌─────────────────────────────────────────────────────┬────────────────────────┐
│ frame                                               │ record                 │
│ varint of 9 bytes                                   │ the plain array, as    │
│ value: (1 << 63) | ((dimensions - 1) << 32)         │ above                  │
│        | u32(lower_bound)                           │                        │
└─────────────────────────────────────────────────────┴────────────────────────┘
```

The frame is a SQLite varint. The value has 64 bits because of `1 << 63`, so its
varint takes all 9 bytes. The low 32 bits of the value hold the lower bound of
the array as a two's complement 32-bit integer. Bits 32 to 39 hold the number of
dimensions minus 1. An array has from 1 to 6 dimensions, as in PostgreSQL. All
the other bits are zero.

Examples:

| Array | Bytes |
| -- | -- |
| `[0:2]={10,20,30}` | `C0 80 80 80 80 80 80 80 00` `04 01 01 01 0A 14 1E` |
| `[-1:0]={1,2}` | `C0 80 80 80 87 FF FF FF FF` `03 09 01 02` |
| `{{1,2},{3,4}}` | `C0 80 80 80 88 80 80 80 01` `03 14 16` `03 09 01 02` `03 01 01 03 04` |

The first 9 bytes are the frame, and the rest is the record of the plain array.
In the frame of the first example the last byte `00` is the lower bound 0. In
the second, the lower bound -1 is `FFFFFFFF`, which is the last byte `FF` and
the 7-bit groups before it. In the third, the byte `88` holds the number of
dimensions minus 1, which is 1.

## Reading

A reader looks at the first varint of the BLOB. It is a 64-bit number, and the
reader keeps it as one:

1. If it is below `1 << 63`, the BLOB is a plain array, and the number is the
   header size of its record. The lower bound is 1.
2. Otherwise the BLOB has a frame. The varint must have taken exactly 9 bytes,
   and the bits of the value other than the top bit, bits 32 to 39 and the low
   32 bits must be zero. The number in bits 32 to 39, plus 1, is the number of
   dimensions, and it must not be more than 6. If not, the array is corrupt.
   The low 32 bits are the lower bound. The record starts after the frame.

The header size of a record is always much smaller than `1 << 63`, so the two
cases never overlap.

Before the reader opens the record, it compares the header size of the record
with the length of the record. Both are compared as 64-bit numbers. A header
size larger than the record is a corrupt array. The reader never turns the header
size into a machine integer before this check, because a 32-bit machine would
keep only its low 32 bits.

A frame around a record with no elements reads as an array of one dimension with
the lower bound 1.

## Writing

A writer follows these rules:

- An array of one dimension with the lower bound 1 is written as a plain array,
  without a frame.
- An array with no elements is written as a plain array, whatever its dimensions
  and its lower bound. An empty array has no bounds.
- Any other array is written with a frame, which has its number of dimensions
  and its lower bound. An array of more than one dimension always has a frame.
- The upper bound of an array is its lower bound plus its length, minus 1. It
  must be below `i32::MAX`. A writer that would store a larger array fails with
  the error "array lower bound is too large". PostgreSQL refuses these arrays
  too.

Because of the first two rules, a frame never surrounds an empty record, and a
frame that holds one dimension never holds the lower bound 1.

## Nested arrays

An array of more than one dimension is an array of arrays. Each element of the
outer array is a BLOB with the stored form of an inner array, and an inner array
has its own frame when it needs one:

```text
{{1,2},{3,4}}

C0 80 80 80 88 80 80 80 01   frame: 2 dimensions, lower bound 1
03 14 16                     outer header: two BLOB elements, of 4 and 5 bytes
03 09 01 02                  the inner array {1,2}
03 01 01 03 04               the inner array {3,4}
```

The frame of the outer array says how many dimensions the array has. That is
how a reader knows whether an element is an inner array. It never decides from
the bytes of the element, because a BLOB element of an array of one dimension,
such as a `bytea`, can look like the record of an array.

All the inner arrays of an array have the same shape, and each dimension has its
own lower bound. A reader that needs the bounds and the length of an inner
dimension reads them from the first element. `ArrayValue::shape` does this.

## Compatibility

The format today has these rules that keep old data and old software safe. They
describe what the code does now, and a later version may change them:

- Every array of one dimension with the lower bound 1 that an earlier version
  wrote is a plain array. It reads as it did, with no change.
- A version that does not know lower bounds must not read an array with another
  bound as if it had the bound 1. The frame is a varint that is larger than any
  record header size, so that version finds a header size larger than the BLOB
  and fails with a corrupt record. Some of its code paths hide that error, so it
  may return NULL instead.
- A version that knows lower bounds but not dimensions refuses a frame that has
  dimensions, because bits 32 to 39 of its value are not zero. It reports a
  corrupt array. A frame with one dimension is the same as before.
- An array of more than one dimension that a version without dimensions wrote
  has no frame. Its inner arrays are BLOB elements of an array of one dimension,
  so this version reads it as an array of one dimension of BLOBs. Nothing
  converts it.
- The format uses no reserved serial type. A newer version of SQLite may give a
  meaning to the numbers that are free now, so a number must not be taken for
  this.

An array with a frame takes 9 bytes more than a plain array.

## Other types that use this format

`int2vector` and `oidvector` are the arrays that the PostgreSQL catalogs use.
Their first subscript is 0, so a value of one of these types is stored as an
array with the lower bound 0, with a frame. See [DESIGN.md](DESIGN.md).

## Code

| What | Where |
| -- | -- |
| Reading and writing the format | `core/vdbe/array_value.rs`: `ArrayValue`, `ArrayView`, `encode_array`, `encode_array_of` |
| Text form | `core/types/array_text.rs` |
| Element access and the array functions | `core/vdbe/array.rs` |
| The instructions | `core/vdbe/execute.rs`, `core/vdbe/insn.rs` |
