//! Compares the bytes that tursopg stores for a value with the bytes in the table page of a
//! PostgreSQL server.
//!
//!     make -C postgres/conformance run-storage-fuzzer
//!
//! For each type that a table of tursopg can have, the test inserts the same values into both
//! programs: fixed edge cases, random values, arrays of them, and results of operators. It then
//! reads the page of PostgreSQL with the extension `pageinspect` and the stored value of tursopg.
//! A type with no values here fails the test, so a new type needs a row in [values_of].
//!
//! The documentation of `functions/datum.rs` lists each difference between the two programs. The
//! test makes the value that tursopg must store from the bytes of PostgreSQL and that list
//! ([as_tursopg_stores]), and compares it with the stored value. So a difference that is not in
//! the list fails the test, and so does a value that does not have the listed form.
//!
//! [the_same_bytes_as_postgres] needs no server. It has the bytes of some values of each type that
//! has a blob with PostgreSQL's bytes. The unit tests of `arrayfuncs` and `jsonb` have the bytes of
//! our own layouts.
//!
//! SEED and GEN_CASES (random values for each type) control the values.

use std::collections::BTreeMap;

use turso_core::{Numeric, Value};

use super::generator::Lcg;
use super::live_pg::LivePg;
use super::{open, pg_fixture};
use crate::Connection;

/// The types that a table of tursopg cannot have. A change of this list needs a change here, so that
/// the test does not lose a type without a failure.
const REFUSED_TYPES: &str = "\
    xml xml[] regoper regoperator regoper[] regoperator[] txid_snapshot[] txid_snapshot \
    pg_ndistinct pg_dependencies tsvector tsquery gtsvector tsvector[] gtsvector[] tsquery[] \
    regconfig regconfig[] regdictionary regdictionary[] int4range int4range[] numrange \
    numrange[] tsrange tsrange[] tstzrange tstzrange[] daterange daterange[] int8range \
    int8range[] jsonpath jsonpath[] regcollation regcollation[] int4multirange nummultirange \
    tsmultirange tstzmultirange datemultirange int8multirange pg_brin_bloom_summary \
    pg_brin_minmax_multi_summary pg_mcv_list pg_snapshot pg_snapshot[] int4multirange[] \
    nummultirange[] tsmultirange[] tstzmultirange[] datemultirange[] int8multirange[]";

/// The user types of the test: an enum and domains over a type of each form.
const USER_TYPES: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE DOMAIN small AS int2;
    CREATE DOMAIN label AS text;
    CREATE DOMAIN amount AS numeric(12, 3);
    CREATE DOMAIN place AS point;
    CREATE DOMAIN ratio AS float4";

/// A type of a column.
struct ColumnType {
    oid: u32,
    /// The name, as in `CREATE TABLE`.
    name: String,
    typname: String,
    /// The built-in type whose values the type or its elements have.
    base: String,
    typdelim: char,
}

impl ColumnType {
    fn is_array(&self) -> bool {
        self.typname.starts_with('_')
    }
}

/// What the test needs from a row of pg_type of the server to read a stored value.
struct StoredType {
    /// The name of the type, or of the type under a domain.
    base: String,
    typlen: i16,
    typalign: usize,
    /// Whether a large value can be in the TOAST table.
    toastable: bool,
    /// The type of the elements, for a type whose values are an `ArrayType`.
    element: Option<u32>,
}

/// The types of the server.
struct Types {
    by_oid: BTreeMap<u32, StoredType>,
    /// The oid in tursopg of each user type and of each label of the enum, by its oid in the
    /// server. The two programs count oids from other numbers.
    our_oids: BTreeMap<u32, u32>,
}

impl Types {
    fn our_oid(&self, oid: u32) -> u32 {
        self.our_oids.get(&oid).copied().unwrap_or(oid)
    }
}

/// A stored value of tursopg. A float is its bits, so that -0 and 0 are different.
#[derive(Debug, PartialEq)]
enum Stored {
    Null,
    Integer(i64),
    Float(u64),
    Text(String),
    Blob(Vec<u8>),
}

#[test]
fn stored_bytes_agree_with_postgres() {
    let Some(pg) = LivePg::connect_from_env() else {
        eprintln!("PG_DSN is not set; skipping");
        return;
    };
    let number = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |text| text.parse().expect("a number"))
    };
    let (seed, random_values) = (number("SEED", 42), number("GEN_CASES", 60) as usize);
    println!("seed: {seed}");
    let mut r = Lcg(seed);

    pg_fixture(&pg, USER_TYPES);
    pg.query("CREATE EXTENSION IF NOT EXISTS pageinspect SCHEMA public")
        .expect("the server has the extension pageinspect");
    let conn = open();
    conn.execute(USER_TYPES).expect("tursopg has the types");
    let types = Types {
        by_oid: stored_types(&pg),
        our_oids: user_type_oids(&pg, &conn),
    };

    let mut report = Report::default();
    for column in column_types(&pg) {
        let table = format!("CREATE TABLE stored (x {})", column.name);
        if let Err(error) = conn.execute(&table) {
            assert_eq!(error.sqlstate, "0A000", "{table}: {error}");
            report.refused_types.push(column.name);
            continue;
        }
        let Some(values) = values_of(&column, &mut r, random_values) else {
            panic!("the test has no values of the type {}", column.name);
        };
        pg.query(&table).unwrap();
        // PostgreSQL does not compress a value then, and stores a large one in the TOAST table.
        if types.by_oid[&column.oid].toastable {
            pg.query("ALTER TABLE stored ALTER COLUMN x SET STORAGE EXTERNAL")
                .unwrap();
        }
        compare_column(&pg, &conn, &column, &values, &types, &mut report);
        pg.query("DROP TABLE stored").unwrap();
        conn.execute("DROP TABLE stored").unwrap();
    }
    report.finish();
}

/// Values of the types that have PostgreSQL's bytes in a blob, with those bytes, which come from
/// `heap_page_items` of PostgreSQL 18.7. They have no varlena header.
#[rustfmt::skip]
const SAME_BYTES: &[(&str, &str, &str)] = &[
    ("numeric", "0", "0080"),
    ("numeric", "-12345.678", "81a1010029097c1a"),
    ("numeric", "1e256", "000040000100"),
    ("numeric", "1e-64", "4000f0ff0100"),
    ("numeric", "NaN", "00c0"),
    ("numeric", "-Infinity", "00f0"),
    ("bit(11)", "10110111011", "0b000000b760"),
    ("bit varying", "101", "03000000a0"),
    ("aclitem", "=r/postgres", "000000000a0000000200000000000000"),
    ("aclitem", "postgres=r*w/postgres", "0a0000000a0000000600000002000000"),
    ("path", "[(1,2),(3,4)]", "020000000000000000000000000000000000f03f000000000000004000000000000008400000000000001040"),
    ("path", "((1,2),(3,4))", "020000000100000000000000000000000000f03f000000000000004000000000000008400000000000001040"),
    ("polygon", "((1,2),(3,5),(4,0))", "0300000000000000000010400000000000001440000000000000f03f0000000000000000000000000000f03f00000000000000400000000000000840000000000000144000000000000010400000000000000000"),
    ("point", "(1,2)", "000000000000f03f0000000000000040"),
    ("lseg", "[(1,2),(3,4)]", "000000000000f03f000000000000004000000000000008400000000000001040"),
    ("box", "(1,2),(3,4)", "00000000000008400000000000001040000000000000f03f0000000000000040"),
    ("line", "{1,2,3}", "000000000000f03f00000000000000400000000000000840"),
    ("circle", "<(1,2),3>", "000000000000f03f00000000000000400000000000000840"),
    ("interval", "1 mon 2 days 00:00:03", "c0c62d00000000000200000001000000"),
    ("timetz", "01:00:00+02", "00a493d600000000e0e3ffff"),
    ("tid", "(65537,2)", "010001000200"),
    ("uuid", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc999c0b4ef8bb6d6bb9bd380a11"),
    ("inet", "10.0.0.1/8", "02080a000001"),
    ("inet", "fe80::1/10", "030afe800000000000000000000000000001"),
    ("cidr", "10.0.0.0/8", "02080a000000"),
    ("macaddr", "08:00:2b:01:02:03", "08002b010203"),
    ("macaddr8", "08:00:2b:01:02:03:04:05", "08002b0102030405"),
    ("bytea", "\\x0102ff", "0102ff"),
];

#[test]
fn the_same_bytes_as_postgres() {
    let conn = open();
    for (type_name, text, bytes) in SAME_BYTES {
        let value = conn
            .prepare(format!("SELECT {}::{type_name}", quoted(text)))
            .and_then(|mut statement| statement.run_collect_rows())
            .unwrap()
            .remove(0)
            .remove(0);
        assert_eq!(show(&stored(&value)), *bytes, "{type_name} {text}");
    }
}

/// What the test found. A difference does not stop the test.
#[derive(Default)]
struct Report {
    /// The number of values that are not NULL.
    compared: BTreeMap<String, usize>,
    refused_types: Vec<String>,
    /// The statements that only tursopg refuses, with SQLSTATE 0A000.
    refused_values: Vec<String>,
    differences: Vec<String>,
}

impl Report {
    fn finish(self) {
        let total: usize = self.compared.values().sum();
        println!("types that tursopg refuses: {:?}", self.refused_types);
        println!(
            "{total} values of {} types compared: {:?}",
            self.compared.len(),
            self.compared
        );
        for (name, compared) in &self.compared {
            assert!(*compared > 0, "no value of the type {name} was compared");
        }
        // Two of each type.
        let mut shown = BTreeMap::new();
        for difference in &self.differences {
            let count = shown.entry(difference.split(' ').next()).or_insert(0);
            *count += 1;
            if *count <= 2 {
                println!("{difference}");
            }
        }
        assert!(
            self.differences.is_empty(),
            "{} differences",
            self.differences.len()
        );
        assert_eq!(self.refused_types.join(" "), REFUSED_TYPES);
        assert!(
            self.refused_values.is_empty(),
            "only tursopg refuses {} values: {:?}",
            self.refused_values.len(),
            &self.refused_values[..self.refused_values.len().min(20)]
        );
    }
}

/// Inserts each value into the table `stored` of both programs and compares the bytes.
fn compare_column(
    pg: &LivePg,
    conn: &Connection,
    column: &ColumnType,
    values: &[String],
    types: &Types,
    report: &mut Report,
) {
    // Each value that tursopg stored, with the place of its row in the server.
    let mut inserted = Vec::new();
    pg.query("SAVEPOINT one").unwrap();
    for value in values {
        let insert = format!("INSERT INTO stored SELECT {value}");
        // The place of the row in the table, such as `(0,1)`.
        let theirs = pg
            .query(&format!(
                "RELEASE one; SAVEPOINT one; {insert} RETURNING ctid"
            ))
            .map(|rows| rows[0][0].clone().unwrap())
            .map_err(|error| error.sqlstate);
        if theirs.is_err() {
            pg.query("ROLLBACK TO one").unwrap();
        }
        let ours = conn
            .execute(&insert)
            .map_err(|error| error.sqlstate.to_string());
        match (theirs, ours) {
            (Ok(place), Ok(())) => inserted.push((value, Some(place))),
            (Err(theirs), Err(ours)) if theirs == ours || ours == "0A000" => {}
            (Ok(_), Err(ours)) if ours == "0A000" => {
                report
                    .refused_values
                    .push(format!("{} {value}", column.name));
                pg.query("ROLLBACK TO one").unwrap();
            }
            (theirs, ours) => {
                report.differences.push(format!(
                    "{} {value}: PostgreSQL {theirs:?}, tursopg {ours:?}",
                    column.name
                ));
                if ours.is_ok() {
                    inserted.push((value, None));
                } else {
                    pg.query("ROLLBACK TO one").unwrap();
                }
            }
        }
    }
    pg.query("RELEASE one").unwrap();
    let theirs = postgres_rows(pg, types.by_oid[&column.oid].typlen);
    let ours = conn
        .prepare("SELECT x FROM stored")
        .and_then(|mut statement| statement.run_collect_rows())
        .expect("the stored values are read");
    // A scan gives the rows in the order of the statements.
    assert_eq!(ours.len(), inserted.len());
    let received = received_rows(pg, conn, column);
    let mut compared = 0;
    for ((value, place), ours) in inserted.into_iter().zip(ours) {
        let Some(place) = place else {
            continue;
        };
        let theirs = theirs[&place].as_deref();
        compared += usize::from(theirs.is_some());
        let expected = theirs.map_or(Stored::Null, |bytes| {
            in_a_record(as_tursopg_stores(bytes, column.oid, types))
        });
        let stored_values = [
            ("stored", Some(stored(&ours[0]))),
            (
                "received",
                received.get(&place).map(|value| in_a_record(stored(value))),
            ),
        ];
        for (how, ours) in stored_values {
            // A NULL is not sent.
            let Some(ours) = ours.filter(|ours| *ours != expected) else {
                continue;
            };
            report.differences.push(format!(
                "{} {value}\n  PostgreSQL {}\n  expected   {}\n  {how:<10} {}",
                column.name,
                theirs.map_or("NULL".to_string(), hex),
                show(&expected),
                show(&ours)
            ));
        }
    }
    report.compared.insert(column.name.clone(), compared);
}

/// What tursopg makes from the binary form that a client sends for each value of the table
/// `stored` of the server, by the place of the row. The receive function of a type makes its
/// stored bytes in code of its own.
///
/// Empty for a type whose received value is not the sent value or that has no binary form:
/// - `array_recv` leaves out a null bitmap with no NULL, and `int2vectorrecv` and `oidvectorrecv`
///   refuse an empty vector,
/// - the type modifier is not applied here,
/// - the oid of a user type is not the same in the two programs,
/// - SQL cannot call the send function of `aclitem` or `refcursor`.
fn received_rows(pg: &LivePg, conn: &Connection, column: &ColumnType) -> BTreeMap<String, Value> {
    if column.is_array()
        || column.name.contains('(')
        || column.oid >= turso_pg_catalog::FIRST_NORMAL_OBJECT_ID
        || matches!(
            column.typname.as_str(),
            "int2vector" | "oidvector" | "aclitem" | "refcursor"
        )
    {
        return BTreeMap::new();
    }
    let query = |sql: String| pg.query(&sql).unwrap().into_iter();
    let send = query(format!(
        "SELECT typsend::oid::regproc FROM pg_type WHERE oid = {}",
        column.oid
    ))
    .next()
    .and_then(|mut row| row.remove(0))
    .expect("the type is in pg_type");
    let ty = turso_core::ast::DialectType {
        id: turso_core::ast::TypeId(column.oid),
        modifier: turso_core::ast::TypeMod(-1),
    };
    query(format!(
        "SELECT ctid, encode({send}(x), 'hex') FROM stored WHERE x IS NOT NULL"
    ))
    .map(|mut row| {
        let bytes = unhex(row[1].as_deref().unwrap());
        let value = crate::values::binary_value(&bytes, ty, conn.inner())
            .unwrap_or_else(|error| panic!("{} {}: {error}", column.name, hex(&bytes)));
        (row.remove(0).unwrap(), value)
    })
    .collect()
}

/// The bytes of the column of each row in the pages of the table `stored`, without the varlena
/// header, by the place of the row. None for a NULL.
fn postgres_rows(pg: &LivePg, typlen: i16) -> BTreeMap<String, Option<Vec<u8>>> {
    let sql = "
        SELECT i.t_ctid, encode(i.t_data, 'hex'), i.t_bits
        FROM generate_series(0, pg_relation_size('stored') / current_setting('block_size')::int - 1)
             AS block,
             public.heap_page_items(public.get_raw_page('stored', block::int)) AS i
        -- The page also has the rows that a ROLLBACK removed.
        WHERE i.t_ctid IN (SELECT ctid FROM stored)";
    pg.query(sql)
        .unwrap()
        .into_iter()
        .map(|row| {
            let place = row[0].clone().unwrap();
            // The only column is NULL when the row has a null bitmap.
            if row[2].is_some() {
                return (place, None);
            }
            let bytes = unhex(row[1].as_deref().expect("a row has data"));
            let bytes = if typlen != -1 {
                bytes
            } else if bytes[0] == 1 {
                toasted(pg, &bytes)
            } else if bytes[0] & 1 == 1 {
                // The varlena header of 1 byte of a short value.
                assert_eq!(usize::from(bytes[0] >> 1), bytes.len());
                bytes[1..].to_vec()
            } else {
                let word = u32::from_le_bytes(bytes[..4].try_into().unwrap());
                assert_eq!(word as usize, bytes.len() << 2, "a compressed value");
                bytes[4..].to_vec()
            };
            (place, Some(bytes))
        })
        .collect()
}

/// The value that the TOAST pointer `pointer` names: a header of 2 bytes and a `varatt_external`.
fn toasted(pg: &LivePg, pointer: &[u8]) -> Vec<u8> {
    let (raw_size, value_id, table) =
        (u32_at(pointer, 2), u32_at(pointer, 10), u32_at(pointer, 14));
    let table = pg
        .query(&format!("SELECT {table}::regclass"))
        .unwrap()
        .remove(0)
        .remove(0)
        .unwrap();
    let bytes: Vec<u8> = pg
        .query(&format!(
            "SELECT encode(chunk_data, 'hex') FROM {table} WHERE chunk_id = {value_id}
             ORDER BY chunk_seq"
        ))
        .unwrap()
        .iter()
        .flat_map(|row| unhex(row[0].as_deref().unwrap()))
        .collect();
    assert_eq!(raw_size as usize, bytes.len() + 4, "a compressed value");
    bytes
}

/// The value that tursopg must store for the value of the type `oid` that has the bytes `bytes`,
/// without a varlena header, in PostgreSQL. This and the functions that it calls are the list of
/// differences in the documentation of `functions/datum.rs`, as code.
fn as_tursopg_stores(bytes: &[u8], oid: u32, types: &Types) -> Stored {
    let stored_type = &types.by_oid[&oid];
    if stored_type.element.is_some() {
        return Stored::Blob(our_array(bytes, types));
    }
    let unsigned = || {
        let mut eight = [0; 8];
        eight[..bytes.len()].copy_from_slice(bytes);
        i64::from_le_bytes(eight)
    };
    match stored_type.base.as_str() {
        "mood" => Stored::Integer(i64::from(types.our_oid(u32_at(bytes, 0)))),
        "bool" | "char" | "oid" | "xid" | "cid" | "xid8" | "pg_lsn" => Stored::Integer(unsigned()),
        name if name.starts_with("reg") => Stored::Integer(unsigned()),
        "int2" | "int4" | "int8" | "date" | "time" | "timestamp" | "timestamptz" | "money" => {
            let unused_bits = 64 - 8 * bytes.len() as u32;
            Stored::Integer(unsigned() << unused_bits >> unused_bits)
        }
        "float4" => {
            let float = f32::from_le_bytes(bytes.try_into().unwrap());
            Stored::Float(f64::from(float).to_bits())
        }
        "float8" => Stored::Float(unsigned() as u64),
        "text" | "varchar" | "bpchar" | "json" | "refcursor" => our_text(bytes),
        "name" => {
            let length = bytes.iter().position(|byte| *byte == 0).unwrap();
            our_text(&bytes[..length])
        }
        "jsonb" => Stored::Blob(our_jsonb_container(bytes)),
        // The same bytes.
        _ => Stored::Blob(bytes.to_vec()),
    }
}

/// `value` as a record has it: there is one NaN. A NaN in an array or a point keeps its bits.
fn in_a_record(value: Stored) -> Stored {
    match value {
        Stored::Float(bits) if f64::from_bits(bits).is_nan() => Stored::Float(f64::NAN.to_bits()),
        other => other,
    }
}

fn our_text(bytes: &[u8]) -> Stored {
    Stored::Text(String::from_utf8(bytes.to_vec()).unwrap())
}

/// The layout in the documentation of `functions/arrayfuncs.rs`, from an `ArrayType` of
/// PostgreSQL without its varlena header.
fn our_array(theirs: &[u8], types: &Types) -> Vec<u8> {
    const VARHDRSZ: usize = 4;
    let ndim = u32_at(theirs, 0) as usize;
    let dataoffset = u32_at(theirs, 4) as usize;
    let elemtype = u32_at(theirs, 8);
    let element_type = &types.by_oid[&elemtype];
    let nitems = match ndim {
        0 => 0,
        _ => (0..ndim)
            .map(|i| u32_at(theirs, 12 + 4 * i) as usize)
            .product(),
    };
    let (dimensions, rest) = theirs[12..].split_at(8 * ndim);
    let has_bitmap = dataoffset != 0;
    let bitmap = &rest[..if has_bitmap { nitems.div_ceil(8) } else { 0 }];

    // Offsets in PostgreSQL's bytes count the varlena header.
    let mut at = match dataoffset {
        0 => (VARHDRSZ + 12 + 8 * ndim).next_multiple_of(8),
        offset => offset,
    };
    let mut elements = Vec::new();
    for i in 0..nitems {
        if has_bitmap && bitmap[i / 8] & (1 << (i % 8)) == 0 {
            elements.push(Stored::Null);
            continue;
        }
        at = at.next_multiple_of(element_type.typalign);
        let bytes = &theirs[at - VARHDRSZ..];
        let (bytes, size) = match element_type.typlen {
            -1 => {
                let size = (u32_at(bytes, 0) >> 2) as usize;
                (&bytes[VARHDRSZ..size], size)
            }
            size => (&bytes[..size as usize], size as usize),
        };
        elements.push(as_tursopg_stores(bytes, elemtype, types));
        at += size;
    }

    let integers = || {
        elements.iter().filter_map(|element| match element {
            Stored::Integer(integer) => Some(*integer),
            _ => None,
        })
    };
    // The width of each form of integers from 1 to 7, and whether it has negative integers.
    let integer_forms = [
        (1, true),
        (1, false),
        (2, true),
        (2, false),
        (4, true),
        (4, false),
        (8, true),
    ];
    let integer_form = integer_forms.iter().position(|(width, signed)| {
        let values = 1i128 << (8 * width);
        let lowest = if *signed { -values / 2 } else { 0 };
        integers().all(|integer| (lowest..lowest + values).contains(&i128::from(integer)))
    });
    let integer_form = integer_form.unwrap();
    let float4 = |bits: u64| f64::from_bits(bits) as f32;
    let all_float4 = elements.iter().all(|element| match element {
        Stored::Float(bits) => f64::from(float4(*bits)).to_bits() == *bits,
        _ => true,
    });
    let mut blob_lengths = elements.iter().filter_map(|element| match element {
        Stored::Blob(blob) => Some(blob.len()),
        _ => None,
    });
    let blob_length = blob_lengths.next().unwrap_or(0);
    let one_length = blob_lengths.all(|length| length == blob_length);
    let form = match elements.iter().find(|element| **element != Stored::Null) {
        None => 0,
        Some(Stored::Integer(_)) => 1 + integer_form as u8,
        Some(Stored::Float(_)) if all_float4 => 8,
        Some(Stored::Float(_)) => 9,
        Some(Stored::Text(_)) => 10,
        Some(Stored::Blob(_)) if !one_length => 11,
        Some(Stored::Blob(_)) => 12,
        Some(Stored::Null) => unreachable!(),
    };

    let mut ours = vec![form, ndim as u8 | if has_bitmap { 0x80 } else { 0 }];
    ours.extend(types.our_oid(elemtype).to_le_bytes());
    ours.extend(dimensions);
    ours.extend(bitmap);
    let mut ends = Vec::new();
    let mut data = Vec::new();
    for element in &elements {
        match element {
            // Only its bit in the bitmap.
            Stored::Null => continue,
            Stored::Integer(integer) => {
                data.extend(&integer.to_le_bytes()[..integer_forms[integer_form].0]);
            }
            Stored::Float(bits) if form == 8 => data.extend(float4(*bits).to_le_bytes()),
            Stored::Float(bits) => data.extend(bits.to_le_bytes()),
            Stored::Text(text) => data.extend(text.as_bytes()),
            Stored::Blob(blob) => data.extend(blob),
        }
        ends.extend((data.len() as u32).to_le_bytes());
    }
    match form {
        10 | 11 => ours.extend(ends),
        12 => ours.extend((blob_length as u32).to_le_bytes()),
        _ => {}
    }
    ours.extend(data);
    ours
}

/// The layout in the documentation of `functions/jsonb.rs`, from a `JsonbContainer` of
/// PostgreSQL: a number has no varlena header, and nothing has alignment padding.
fn our_jsonb_container(theirs: &[u8]) -> Vec<u8> {
    const OBJECT: u32 = 0x2000_0000;
    const HAS_OFFSET: u32 = 0x8000_0000;
    const LENGTH: u32 = 0x0FFF_FFFF;
    let header = u32_at(theirs, 0);
    let children = (header & LENGTH) as usize * if header & OBJECT != 0 { 2 } else { 1 };
    let data = &theirs[4 + 4 * children..];

    let mut entries = Vec::new();
    let mut ours = Vec::new();
    let mut start = 0;
    for i in 0..children {
        let entry = u32_at(theirs, 4 + 4 * i);
        let length_or_end = (entry & LENGTH) as usize;
        let end = if entry & HAS_OFFSET != 0 {
            length_or_end
        } else {
            start + length_or_end
        };
        let our_start = ours.len();
        match entry & 0x7000_0000 {
            // A string.
            0 => ours.extend(&data[start..end]),
            // A number, after its alignment padding and its varlena header.
            0x1000_0000 => ours.extend(&data[start.next_multiple_of(4) + 4..end]),
            // A container, after its alignment padding.
            0x5000_0000 => {
                ours.extend(our_jsonb_container(&data[start.next_multiple_of(4)..end]));
            }
            // true, false or null.
            _ => assert_eq!(start, end),
        }
        let ours_length_or_end = if entry & HAS_OFFSET != 0 {
            ours.len()
        } else {
            ours.len() - our_start
        };
        entries.extend((entry & !LENGTH | ours_length_or_end as u32).to_le_bytes());
        start = end;
    }
    [header.to_le_bytes().to_vec(), entries, ours].concat()
}

fn stored(value: &Value) -> Stored {
    match value {
        Value::Null => Stored::Null,
        Value::Numeric(Numeric::Integer(integer)) => Stored::Integer(*integer),
        Value::Numeric(Numeric::Float(float)) => Stored::Float(f64::from(*float).to_bits()),
        Value::Text(text) => Stored::Text(text.as_str().to_string()),
        Value::Blob(blob) => Stored::Blob(blob.to_vec()),
    }
}

fn show(value: &Stored) -> String {
    match value {
        Stored::Blob(blob) => hex(blob),
        other => format!("{other:?}"),
    }
}

/// Each type of the server.
fn stored_types(pg: &LivePg) -> BTreeMap<u32, StoredType> {
    let sql = "
        SELECT t.oid, coalesce(base.typname, t.typname), t.typlen,
               CASE t.typalign WHEN 'c' THEN 1 WHEN 's' THEN 2 WHEN 'i' THEN 4 ELSE 8 END,
               CASE WHEN t.typsubscript = 'array_subscript_handler'::regproc THEN t.typelem END,
               t.typstorage <> 'p'
        FROM pg_type t LEFT JOIN pg_type base ON base.oid = t.typbasetype";
    pg.query(sql)
        .unwrap()
        .into_iter()
        .map(|row| {
            let column = |i: usize| row[i].as_deref().unwrap();
            let stored_type = StoredType {
                base: column(1).to_string(),
                typlen: column(2).parse().unwrap(),
                typalign: column(3).parse().unwrap(),
                toastable: column(5) == "t",
                element: row[4].as_deref().map(|oid| oid.parse().unwrap()),
            };
            (column(0).parse().unwrap(), stored_type)
        })
        .collect()
}

/// The oid in PostgreSQL and in tursopg of each user type and of each label of the enum.
fn user_type_oids(pg: &LivePg, conn: &Connection) -> BTreeMap<u32, u32> {
    let mut oids = BTreeMap::new();
    let mut add = |sql: &str| {
        let theirs = pg.query(sql).unwrap();
        let ours = conn.prepare(sql).unwrap().run_collect_rows().unwrap();
        assert_eq!(theirs.len(), ours.len(), "{sql}");
        for (theirs, ours) in theirs.iter().zip(ours) {
            let theirs = theirs[0].as_ref().unwrap().parse().unwrap();
            let Value::Numeric(Numeric::Integer(ours)) = ours[0] else {
                panic!("{:?} is not an oid", ours[0]);
            };
            oids.insert(theirs, u32::try_from(ours).unwrap());
        }
    };
    add("SELECT oid FROM pg_enum WHERE enumtypid = 'mood'::regtype ORDER BY enumsortorder");
    for (name, _) in user_types(pg) {
        add(&format!("SELECT '{name}'::regtype::oid"));
    }
    oids
}

/// The name of each user type on the server, and of the built-in type whose values it has. An enum
/// has its own values.
fn user_types(pg: &LivePg) -> Vec<(String, String)> {
    // `pg_fixture` makes a schema for this test only.
    let sql = "
        SELECT t.typname, coalesce(base.typname, t.typname)
        FROM pg_type t LEFT JOIN pg_type base ON base.oid = t.typbasetype
        WHERE t.typnamespace = current_schema()::regnamespace AND t.typtype IN ('d', 'e')
        ORDER BY t.oid";
    let name = |text: &Option<String>| text.clone().expect("a type has a name");
    let rows = pg.query(sql).unwrap();
    rows.iter()
        .map(|row| (name(&row[0]), name(&row[1])))
        .collect()
}

/// The types that a column can have: each type of the server that is not a pseudo-type or a row
/// type, the user types, and some types with a modifier.
fn column_types(pg: &LivePg) -> Vec<ColumnType> {
    let mut names: Vec<String> = pg
        .query(
            "SELECT format_type(oid, NULL) FROM pg_type t
             WHERE typnamespace = 'pg_catalog'::regnamespace AND typtype IN ('b', 'r', 'm')
               -- Its input function refuses each value.
               AND typname <> 'pg_node_tree'
               AND NOT EXISTS (SELECT FROM pg_type e
                               WHERE e.typarray = t.oid AND e.typtype IN ('c', 'p'))
             ORDER BY oid",
        )
        .unwrap()
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect();
    let user_types = user_types(pg);
    for (name, _) in &user_types {
        names.push(name.clone());
        names.push(format!("{name}[]"));
    }
    for name in [
        "character(7)",
        "character varying(9)",
        "numeric(20,4)",
        "numeric(6,-2)",
        // A cast to this scale moves a value from the short form of numeric to the long form.
        "numeric(200,100)",
        "bit(11)",
        "bit varying(9)",
        "time(2)",
        "timestamp(3)",
        "timestamptz(0)",
        "interval day to second(1)",
    ] {
        names.push(name.to_string());
        names.push(format!("{name}[]"));
    }
    names
        .into_iter()
        .map(|name| {
            let row = pg
                .query(&format!(
                    "SELECT typname, oid, typdelim FROM pg_type
                     WHERE oid = to_regtype('{name}')"
                ))
                .unwrap()
                .remove(0);
            let column = |i: usize| row[i].clone().unwrap();
            ColumnType {
                name,
                base: {
                    let typname = column(0);
                    let typname = typname.trim_start_matches('_');
                    user_types
                        .iter()
                        .find(|(name, _)| *name == typname)
                        .map_or(typname, |(_, base)| base)
                        .to_string()
                },
                typname: column(0),
                oid: column(1).parse().unwrap(),
                typdelim: column(2).chars().next().unwrap(),
            }
        })
        .collect()
}

/// The expressions to store in a column, or None for a type that has no values here.
fn values_of(column: &ColumnType, r: &mut Lcg, random_values: usize) -> Option<Vec<String>> {
    let is_array = column.is_array();
    let base = column.base.as_str();
    let mut texts: Vec<String> = edge_cases(base)?
        .iter()
        .map(|text| text.to_string())
        .collect();
    texts.extend(large_text(base));
    texts.extend((0..random_values).filter_map(|_| random_text(base, r)));
    let operators = if is_array {
        ARRAY_OPERATORS
    } else {
        operators(base)
    };
    if is_array {
        texts = arrays_of(&texts, column.typdelim, r, random_values);
    }
    let mut values = vec!["NULL".to_string()];
    for text in &texts {
        let value = format!("{}::{}", quoted(text), column.name);
        if !operators.is_empty() {
            let operator = r.pick(operators);
            values.push(operator.replace('$', &format!("({value})")));
        }
        values.push(value);
    }
    if column.name == "jsonb" {
        values.extend(LONG_JSONB.iter().map(|value| value.to_string()));
    }
    if is_array && matches!(base, "float4" | "float8") {
        values.push(format!("ARRAY[-('NaN'::{base}), 0.1::{base}, NULL]"));
        values.push(format!("ARRAY[-('NaN'::{base})]"));
    }
    Some(values)
}

/// Each 32nd JEntry of a container has an offset in place of a length. These containers have more
/// children than that, of each kind.
const LONG_JSONB: &[&str] = &[
    "(SELECT jsonb_agg(i) FROM generate_series(1, 32) i)",
    "(SELECT jsonb_agg(i) FROM generate_series(1, 33) i)",
    "(SELECT jsonb_agg(repeat('x', i % 7)) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_agg(CASE i % 4 WHEN 0 THEN to_jsonb(i) WHEN 1 THEN '[1.5]' WHEN 2 THEN '\"ab\"'
                       ELSE 'null' END) FROM generate_series(1, 100) i)",
    "(SELECT jsonb_object_agg('k' || i, i) FROM generate_series(1, 70) i)",
];

/// Texts of arrays whose elements have the texts `elements`.
fn arrays_of(elements: &[String], delimiter: char, r: &mut Lcg, count: usize) -> Vec<String> {
    let element = |r: &mut Lcg| {
        if r.one_in(5) {
            return "NULL".to_string();
        }
        let text = r.pick(elements).replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{text}\"")
    };
    let delimiter = delimiter.to_string();
    let mut arrays = vec!["{}".to_string(), "{NULL}".to_string()];
    // Each edge case is an element of some array.
    for pair in elements.chunks(2) {
        let quoted: Vec<String> = pair
            .iter()
            .map(|text| format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"")))
            .collect();
        arrays.push(format!("{{{}}}", quoted.join(&delimiter)));
    }
    // An array that is too large for one page of PostgreSQL.
    let many: Vec<String> = (0..3000)
        .map(|i| format!("\"{}\"", elements[i % 2].replace('\\', "\\\\")))
        .collect();
    arrays.push(format!("{{{}}}", many.join(&delimiter)));
    // Arrays with few elements that are not NULL, on both sides of a word of the null bitmap.
    for length in [63, 64, 65, 129, 700] {
        let sparse: Vec<String> = (0..length)
            .map(|i| match i % 9 == 0 || i + 1 == length {
                true => element(r),
                false => "NULL".to_string(),
            })
            .collect();
        arrays.push(format!("{{{}}}", sparse.join(&delimiter)));
    }
    for _ in 0..count {
        let row = |r: &mut Lcg, length: usize| {
            let row: Vec<String> = (0..length).map(|_| element(r)).collect();
            format!("{{{}}}", row.join(&delimiter))
        };
        // Nine elements need a second byte of the null bitmap.
        let most = if r.one_in(10) { 300 } else { 10 };
        let length = 1 + r.below(most);
        arrays.push(match r.below(4) {
            0 => {
                let rows: Vec<String> = (0..1 + r.below(3)).map(|_| row(r, length)).collect();
                format!("{{{}}}", rows.join(&delimiter))
            }
            1 => {
                let lower = r.below(9) as i32 - 4;
                let upper = lower + length as i32 - 1;
                format!("[{lower}:{upper}]={}", row(r, length))
            }
            _ => row(r, length),
        });
    }
    arrays
}

/// Expressions that make an array from the array `$`.
const ARRAY_OPERATORS: &[&str] = &[
    "$ || $",
    "$[1:2]",
    "$[2:]",
    "array_append($[:3], NULL)",
    "array_append($, $[1])",
    "array_prepend($[2], $)",
    "array_remove($[1:8], NULL)",
    "array_replace($, NULL, NULL)",
    "array_reverse($)",
    "trim_array($, 0)",
    "(SELECT array_agg(e) FROM unnest($) e)",
    "ARRAY[$, $]",
];

/// Expressions that make a value of the type `typname` from the value `$` of it.
fn operators(typname: &str) -> &'static [&'static str] {
    match typname {
        "numeric" => &[
            "$ + 1",
            "$ - $",
            "$ * $",
            "- $",
            "abs($)",
            "$ / 7",
            "round($, 2)",
            "trunc($, -2)",
            "$ % 10",
            "trim_scale($)",
            "sign($)",
            "sqrt(abs($))",
            "$ * 1e200",
            "$ * 1e-200",
        ],
        "int2" | "int4" | "int8" => &["- $", "abs($)", "$ / 3"],
        "float4" | "float8" => &["- $", "$ / 3", "$ * $", "abs($)"],
        "text" => &["$ || $", "upper($)", "left($, -1)", "repeat($, 3)"],
        "bytea" => &["$ || $", "substr($, 2)"],
        "varbit" => &["$ || $", "~ $", "$ << 3", "substring($ from 2)"],
        "path" => &["$ + point '(1,2)'", "popen($)", "pclose($)"],
        // polygon(5, circle($)) depends on the sine of the C library, whose last bit differs.
        "polygon" => &["polygon(box($))"],
        "interval" => &["- $", "$ + $", "justify_interval($)", "$ / 7"],
        "timestamptz" | "timestamp" => &["$ + interval '1 mon'"],
        "jsonb" => &[
            "$ || $",
            "jsonb_build_array($, $)",
            "jsonb_build_object('k', $, 'long key', 1)",
            "jsonb_strip_nulls($)",
            "to_jsonb($::text)",
            "$ #- '{a}'",
        ],
        _ => &[],
    }
}

/// Texts of values at the limits of the stored form of the type, or None for a type that the test
/// does not know.
fn edge_cases(typname: &str) -> Option<&'static [&'static str]> {
    Some(match typname {
        "bool" => &["t", "f"],
        "char" => &["A", "", "\\001", "\\377", " "],
        // Two values that follow each other are an array. An integer in an array has the smallest
        // width that holds the largest and the smallest element.
        "int2" => &[
            "127", "-128", "127", "128", "-128", "-129", "32767", "-32768",
        ],
        "int4" => &[
            "127",
            "-128",
            "127",
            "128",
            "-128",
            "-129",
            "32767",
            "-32768",
            "32767",
            "32768",
            "-32768",
            "-32769",
            "2147483647",
            "-2147483648",
        ],
        "int8" => &[
            "127",
            "-128",
            "127",
            "128",
            "-128",
            "-129",
            "32767",
            "-32768",
            "32767",
            "32768",
            "-32768",
            "-32769",
            "2147483647",
            "-2147483648",
            "2147483647",
            "2147483648",
            "-2147483648",
            "-2147483649",
            "9223372036854775807",
            "-9223372036854775808",
        ],
        "oid" | "xid" | "cid" => &["0", "1", "2147483648", "4294967295"],
        "xid8" => &["0", "9223372036854775808", "18446744073709551615"],
        "tid" => &["(0,0)", "(0,1)", "(65537,2)", "(4294967295,65535)"],
        "pg_lsn" => &["0/0", "1/2", "FFFFFFFF/FFFFFFFF"],
        "regproc" => &["-", "now", "1"],
        "regprocedure" => &["-", "abs(integer)", "1"],
        "regoper" => &["0", "1"],
        "regoperator" => &["0", "+(integer,integer)"],
        "regclass" => &["-", "pg_class", "4294967295"],
        "regtype" => &["-", "integer", "text[]"],
        "regrole" => &["-", "10"],
        "regnamespace" => &["-", "pg_catalog"],
        "regcollation" => &["-", "\"C\""],
        "regconfig" => &["-", "simple"],
        "regdictionary" => &["-", "simple"],
        "float4" => &[
            "0",
            "-0",
            "1.5",
            "0.1",
            "NaN",
            "Infinity",
            "-Infinity",
            "3.4028235e38",
            "1e-45",
        ],
        "float8" => &[
            "0",
            "-0",
            "3",
            "0.1",
            "NaN",
            "Infinity",
            "-Infinity",
            "1.7976931348623157e308",
            "5e-324",
        ],
        // The short header holds a display scale to 63 and a weight from -64 to 63.
        "numeric" => &[
            "0",
            "0.00",
            "-0",
            "1",
            "-1",
            "9999",
            "10000",
            "10000.0000",
            "1.50",
            "0.0001",
            "0.00001",
            "NaN",
            "Infinity",
            "-Infinity",
            "1e255",
            "1e256",
            "-1e256",
            "1e300",
            "1e-252",
            "1e-256",
            "1e-260",
            "1e-63",
            "1e-64",
            "-1e-63",
            "0e-63",
            "0e-64",
            "5e-300",
            "123456789012345678901234567890.123456789",
        ],
        "money" => &["0", "12.34", "-0.01", "92233720368547758.07"],
        "text" | "varchar" | "refcursor" => {
            &["", " ", "a", "h\u{e9}", "NULL", "a\"b\\c'd", "日本語"]
        }
        "bpchar" => &["", " ", "ab  ", "h\u{e9}"],
        "name" => &[
            "",
            "a",
            "h\u{e9}",
            "a_name_of_sixty_three_bytes_____________________________________",
            "a_name_that_is_longer_than_sixty_three_bytes_is_cut_at_the_limit_of_it",
        ],
        "bytea" => &["", "\\x00", "\\x0102ff", "abc"],
        "json" => &["null", "{\"a\": 1, \"a\":2}", " [1 , 2] "],
        "jsonb" => &[
            "null",
            "true",
            "false",
            "\"\"",
            "\"a\"",
            "0",
            "-0.0",
            "1.50",
            "1e300",
            "1e-100",
            "[]",
            "{}",
            "[[]]",
            "[{}]",
            "{\"a\": []}",
            "{\"b\": 1, \"a\": 2, \"b\": 3}",
            "[1, \"b\", null, true]",
            "[\"a\", 1.5, \"bc\", 2, \"def\", 3, \"\", 4]",
            "{\"aa\": 1, \"b\": \"x\", \"\": null, \"ccc\": {\"d\": [1, 2.5]}}",
            "{\"\\u00e9\": \"\\n\\\"\"}",
        ],
        "xml" => &["", "<a/>", "<a>b</a>", "text"],
        "date" => &[
            "2000-01-01",
            "4713-11-24 BC",
            "5874897-12-31",
            "infinity",
            "-infinity",
        ],
        "time" => &["00:00", "24:00", "23:59:59.999999"],
        "timetz" => &[
            "00:00+00",
            "24:00-15:59",
            "12:30:00.5+05:45",
            "00:00:01+15:59:59",
        ],
        "timestamp" | "timestamptz" => &[
            "2000-01-01 00:00",
            "1999-12-31 23:59:59.999999",
            "infinity",
            "-infinity",
            "4713-11-25 00:00 BC",
            "294276-12-30 12:00",
        ],
        "interval" => &[
            "0",
            "1 mon 2 days 00:00:01",
            "-1 mon +2 days -00:00:00.000001",
            "infinity",
            "-infinity",
            "178000000 years",
        ],
        "uuid" => &[
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ],
        "inet" => &[
            "10.0.0.1/8",
            "0.0.0.0/0",
            "255.255.255.255",
            "::1",
            "fe80::1/10",
            "::/0",
        ],
        "cidr" => &[
            "10.0.0.0/8",
            "0.0.0.0/0",
            "255.255.255.255",
            "::1/128",
            "fe80::/10",
        ],
        "macaddr" => &[
            "00:00:00:00:00:00",
            "08:00:2b:01:02:03",
            "ff:ff:ff:ff:ff:ff",
        ],
        "macaddr8" => &["00:00:00:00:00:00:00:00", "08:00:2b:01:02:03:04:05"],
        "bit" => &["0", "1", "10110", "10110111", "101101110"],
        "varbit" => &[
            "",
            "0",
            "1",
            "10110111",
            "101101110",
            "1011011101101101110110110111011011",
        ],
        "point" => &["(1,2)", "(-0,0)", "(NaN,Infinity)", "(1e300,5e-324)"],
        "line" => &["{1,2,3}", "{0,-1,0.5}", "[(1,2),(3,4)]", "{1,0,NaN}"],
        "lseg" => &["[(1,2),(3,4)]", "[(0,0),(0,0)]"],
        "box" => &["(1,2),(3,4)", "(3,4),(1,2)", "(1,4),(3,2)"],
        "path" => &[
            "[(1,2),(3,4)]",
            "((1,2),(3,4))",
            "[(1,2)]",
            "((1,2),(3,4),(5,0))",
        ],
        "polygon" => &[
            "((1,2))",
            "((1,2),(3,4),(5,0))",
            "((-1,-2),(3,4),(5,-9),(0,0))",
        ],
        "circle" => &["<(1,2),3>", "<(0,0),0>"],
        "int2vector" => &["", "1", "1 2", "-32768 0 32767"],
        "oidvector" => &["", "1", "1 2", "4294967295 0 3"],
        "aclitem" => &[
            "=r/postgres",
            "postgres=arwdDxtm/postgres",
            "postgres=r*w/postgres",
        ],
        "mood" => &["sad", "ok", "happy"],
        _ => return None,
    })
}

/// The text of a value that is too large for one page of PostgreSQL.
fn large_text(typname: &str) -> Option<String> {
    let join = |count: usize, separator: &str, item: &dyn Fn(usize) -> String| {
        (0..count).map(item).collect::<Vec<_>>().join(separator)
    };
    Some(match typname {
        "text" | "varchar" | "bpchar" | "refcursor" => join(3000, " ", &|i| (i * 7).to_string()),
        "bytea" => format!("\\x{}", "00ff10".repeat(5000)),
        "json" => format!("[{}]", join(3000, ",", &|i| i.to_string())),
        "jsonb" => {
            let pair = |i| format!("\"key {i}\": [{i}, \"{i}\", {{\"a\": {i}.50}}]");
            format!("{{{}}}", join(1000, ",", &pair))
        }
        "varbit" => "1011000".repeat(20_000),
        "path" | "polygon" => format!("({})", join(1000, ",", &|i| format!("({i},{})", i * i))),
        "numeric" => format!("{0}.{0}", "1234567890".repeat(1600)),
        _ => return None,
    })
}

/// The text of a random value, or None for a type whose edge cases are enough.
fn random_text(typname: &str, r: &mut Lcg) -> Option<String> {
    let bits = |r: &mut Lcg| {
        let bits = (r.below(1 << 31) as u64) << 33 ^ (r.below(1 << 31) as u64) << 16;
        let bits = bits ^ r.below(1 << 31) as u64;
        // Numbers of each size.
        bits >> r.below(64)
    };
    let float = |r: &mut Lcg| match r.below(3) {
        0 => format!("{}", r.below(2000) as f64 / 8.0 - 100.0),
        1 => format!("{:e}", (r.below(1 << 31) as f64 - 1e9) / 3.0),
        _ => format!("{}", r.below(100)),
    };
    let points = |r: &mut Lcg, count: usize| {
        let points: Vec<String> = (0..count)
            .map(|_| format!("({},{})", float(r), float(r)))
            .collect();
        points.join(",")
    };
    let time = |r: &mut Lcg| {
        let (h, m, s) = (r.below(24), r.below(60), r.below(60));
        format!("{h:02}:{m:02}:{s:02}.{:06}", r.below(1_000_000))
    };
    let date = |r: &mut Lcg| {
        let latest = if r.one_in(3) { 9999 } else { 2100 };
        let year = 1 + r.below(latest);
        format!("{year:04}-{:02}-{:02}", 1 + r.below(12), 1 + r.below(28))
    };
    let hex_bytes = |r: &mut Lcg, count: usize| -> String {
        (0..count)
            .map(|_| format!("{:02x}", r.below(256)))
            .collect()
    };
    Some(match typname {
        "int2" => (bits(r) as i16).to_string(),
        "int4" => (bits(r) as i32).to_string(),
        "int8" => (bits(r) as i64).to_string(),
        "oid" | "xid" | "cid" => (bits(r) as u32).to_string(),
        "xid8" => bits(r).to_string(),
        "tid" => format!("({},{})", bits(r) as u32, bits(r) as u16),
        "pg_lsn" => format!("{:X}/{:X}", bits(r) as u32, bits(r) as u32),
        "float4" => format!("{:e}", f32::from_bits(r.below(0x7f80_0000) as u32)),
        "float8" => format!("{:e}", f64::from_bits(bits(r) % 0x7ff0_0000_0000_0000)),
        "numeric" => random_numeric(r),
        "money" => format!("{}.{:02}", bits(r) as i32, r.below(100)),
        "text" | "varchar" | "bpchar" | "refcursor" | "name" => random_string(r),
        "bytea" => {
            let count = r.below(200);
            format!("\\x{}", hex_bytes(r, count))
        }
        "json" | "jsonb" => random_json(r, 3),
        "date" => date(r),
        "time" => time(r),
        "timetz" => format!(
            "{}{:+03}:{:02}",
            time(r),
            r.below(31) as i32 - 15,
            r.below(60)
        ),
        "timestamp" => format!("{} {}", date(r), time(r)),
        "timestamptz" => format!("{} {}{:+03}", date(r), time(r), r.below(25) as i32 - 12),
        "interval" => format!(
            "{} months {} days {} seconds {} microseconds",
            r.below(5000) as i32 - 2500,
            r.below(5000) as i32 - 2500,
            bits(r) as i32,
            r.below(1_000_000)
        ),
        "uuid" => hex_bytes(r, 16),
        "macaddr" => hex_bytes(r, 6),
        "macaddr8" => hex_bytes(r, 8),
        "inet" if r.one_in(2) => {
            let address = bits(r) as u32;
            format!("{}/{}", std::net::Ipv4Addr::from(address), r.below(33))
        }
        "inet" => {
            let address = u128::from(bits(r)) << 64 | u128::from(bits(r));
            format!("{}/{}", std::net::Ipv6Addr::from(address), r.below(129))
        }
        "cidr" => {
            let length = r.below(33) as u32;
            let mask = u32::MAX.checked_shl(32 - length).unwrap_or(0);
            format!(
                "{}/{length}",
                std::net::Ipv4Addr::from(bits(r) as u32 & mask)
            )
        }
        "bit" | "varbit" => (0..1 + r.below(70)).map(|_| *r.pick(&['0', '1'])).collect(),
        "point" => points(r, 1),
        "lseg" => format!("[{}]", points(r, 2)),
        "box" => points(r, 2),
        "path" | "polygon" => {
            let count = 1 + r.below(6);
            let open = typname == "path" && r.one_in(2);
            let points = points(r, count);
            if open {
                format!("[{points}]")
            } else {
                format!("({points})")
            }
        }
        "circle" => format!("<{},{}>", points(r, 1), r.below(100)),
        "line" => format!("{{{},{},{}}}", float(r), 1 + r.below(9), float(r)),
        "int2vector" | "oidvector" => {
            let numbers: Vec<String> = (0..r.below(12))
                .map(|_| r.below(32768).to_string())
                .collect();
            numbers.join(" ")
        }
        _ => return None,
    })
}

fn random_numeric(r: &mut Lcg) -> String {
    let digits = |r: &mut Lcg, most: usize| -> String {
        // Zeros make groups of four digits that the stored form leaves out.
        let zeros = r.one_in(3);
        (0..r.below(most + 1))
            .map(|_| {
                if zeros && !r.one_in(8) {
                    '0'
                } else {
                    *r.pick(&['0', '1', '5', '9'])
                }
            })
            .collect()
    };
    let sign = if r.one_in(2) { "-" } else { "" };
    let (whole, fraction) = (digits(r, 40), digits(r, 70));
    let exponent = match r.below(3) {
        0 => format!("e{}", r.below(600) as i32 - 300),
        _ => String::new(),
    };
    format!("{sign}0{whole}.{fraction}0{exponent}")
}

fn random_string(r: &mut Lcg) -> String {
    let characters = [
        'a',
        'Z',
        '0',
        ' ',
        '\'',
        '"',
        '\\',
        ',',
        '{',
        '\u{e9}',
        '\u{65e5}',
        '\u{1f600}',
    ];
    let most = if r.one_in(4) { 200 } else { 12 };
    (0..r.below(most)).map(|_| *r.pick(&characters)).collect()
}

fn random_json(r: &mut Lcg, depth: usize) -> String {
    let string = |r: &mut Lcg| serde_json::Value::from(random_string(r)).to_string();
    match r.below(if depth == 0 { 4 } else { 7 }) {
        0 => r.pick(&["null", "true", "false"]).to_string(),
        1 => json_number(&random_numeric(r)),
        2 | 3 => string(r),
        4 => {
            let items: Vec<String> = (0..random_count(r))
                .map(|_| random_json(r, depth - 1))
                .collect();
            format!("[{}]", items.join(","))
        }
        _ => {
            let pairs: Vec<String> = (0..random_count(r))
                .map(|_| format!("{}:{}", string(r), random_json(r, depth - 1)))
                .collect();
            format!("{{{}}}", pairs.join(","))
        }
    }
}

/// The number of children of a `jsonb` container. Each 32nd child has an offset in its `JEntry`, and
/// the others have a length.
fn random_count(r: &mut Lcg) -> usize {
    let most = if r.one_in(10) { 80 } else { 6 };
    r.below(most)
}

/// `numeric` without the zeros before its first digit, which JSON does not allow.
fn json_number(numeric: &str) -> String {
    let (sign, digits) = match numeric.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", numeric),
    };
    let digits = digits.trim_start_matches('0');
    let zero = if digits.starts_with(|c: char| c.is_ascii_digit()) {
        ""
    } else {
        "0"
    };
    format!("{sign}{zero}{digits}")
}

/// A string constant of SQL.
fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn unhex(digits: &str) -> Vec<u8> {
    (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}
