//! What the test reads from the PostgreSQL server: its types, and the bytes in its table pages.

use std::collections::BTreeMap;

use turso_core::{Numeric, Value};

use super::super::live_pg::LivePg;
use super::layouts::u32_at;
use crate::Connection;

/// A type of a column.
pub(super) struct ColumnType {
    pub(super) oid: u32,
    /// The name, as in `CREATE TABLE`.
    pub(super) name: String,
    pub(super) is_array: bool,
    /// The type whose values the column or the elements of its arrays have: a built-in type or an
    /// enum, and not a domain.
    pub(super) base: String,
    /// Whether the type or its domain has a type modifier, such as `(12,3)`.
    pub(super) has_modifier: bool,
    /// Whether the type or its elements are an enum or a domain. The two programs give such a type
    /// different oids.
    pub(super) is_user_type: bool,
    /// The character between two elements in the text of an array.
    pub(super) typdelim: char,
    /// The types that a cast makes this type from. Empty for a type with a modifier.
    pub(super) cast_sources: Vec<CastSource>,
}

pub(super) struct CastSource {
    pub(super) typname: String,
    /// The name, as in a cast.
    pub(super) name: String,
}

/// The types of the test: each type in pg_catalog that is not a pseudo-type or a row type, except
/// `pg_node_tree`, the user types, and some types with other names or with a modifier.
pub(super) fn column_types(pg: &LivePg) -> Vec<ColumnType> {
    let built_in = "
        SELECT format_type(oid, NULL) FROM pg_type t
        WHERE typnamespace = 'pg_catalog'::regnamespace AND typtype IN ('b', 'r', 'm')
          -- Its input function refuses each value. The documentation of functions/datum.rs has the
          -- difference between the two programs.
          AND typname <> 'pg_node_tree'
          AND NOT EXISTS (SELECT FROM pg_type e
                          WHERE e.typarray = t.oid AND e.typtype IN ('c', 'p'))
        ORDER BY oid";
    let other_names = [
        // `character` and `bit` have the length 1. These have no length.
        "bpchar",
        "\"bit\"",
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
    ];
    let mut names: Vec<String> = rows(pg, built_in).into_iter().map(|[name]| name).collect();
    let other_names = other_names.map(String::from);
    for name in user_types(pg).into_iter().chain(other_names) {
        names.push(format!("{name}[]"));
        names.push(name);
    }
    // A domain that is in each database.
    names.push("information_schema.sql_identifier".to_string());
    names
        .into_iter()
        .map(|name| column_type(pg, name))
        .collect()
}

fn column_type(pg: &LivePg, name: String) -> ColumnType {
    // `value` is the type of the elements of an array type, and the type itself for another type.
    let sql = format!(
        "SELECT t.oid, t.typdelim, value.oid <> t.oid,
                coalesce(base.typname, value.typname), value.typtypmod <> -1,
                value.typtype IN ('d', 'e')
         FROM pg_type t
         JOIN pg_type value ON value.oid = coalesce(
             (SELECT e.oid FROM pg_type e WHERE e.typarray = t.oid), t.oid)
         LEFT JOIN pg_type base ON base.oid = value.typbasetype
         WHERE t.oid = to_regtype('{name}')"
    );
    let [oid, typdelim, is_array, base, domain_has_modifier, is_user_type] =
        rows(pg, &sql).remove(0);
    // A column of the type `character` or `bit` has the length 1.
    let has_length_1 = matches!(name.trim_end_matches("[]"), "character" | "bit");
    let has_modifier = has_length_1 || name.contains('(') || domain_has_modifier == "t";
    let cast_sources = if has_modifier {
        Vec::new()
    } else {
        cast_sources(pg, &oid)
    };
    ColumnType {
        oid: oid.parse().unwrap(),
        is_array: is_array == "t",
        base,
        has_modifier,
        is_user_type: is_user_type == "t",
        cast_sources,
        typdelim: typdelim.parse().unwrap(),
        name,
    }
}

fn cast_sources(pg: &LivePg, oid: &str) -> Vec<CastSource> {
    // The points of polygon(circle) depend on the sine of the C library, whose last bit differs.
    let sql = format!(
        "SELECT source.typname, format_type(source.oid, NULL)
         FROM pg_cast JOIN pg_type source ON source.oid = castsource
         WHERE casttarget = {oid} AND castsource <> casttarget
           AND (castsource, casttarget) <> ('circle'::regtype, 'polygon'::regtype)
         ORDER BY source.oid"
    );
    let sources = rows(pg, &sql).into_iter();
    sources
        .map(|[typname, name]| CastSource { typname, name })
        .collect()
}

/// What the test needs from a row of pg_type to read a value in a page.
pub(super) struct StoredType {
    /// The name of the type, or of the type under a domain.
    pub(super) base: String,
    /// Whether the type is an enum or a domain over one.
    pub(super) is_enum: bool,
    pub(super) typlen: i16,
    pub(super) typalign: usize,
    /// Whether a large value can be in the TOAST table.
    pub(super) toastable: bool,
    /// Whether the values are an `ArrayType`: an array type, `int2vector` or `oidvector`.
    pub(super) is_array_type: bool,
}

/// The types of the server.
pub(super) struct Types {
    by_oid: BTreeMap<u32, StoredType>,
    /// The oid in tursopg of each user type and of each label of an enum, by its oid in the
    /// server. The two programs count oids from different numbers.
    our_oids: BTreeMap<u32, u32>,
}

impl Types {
    pub(super) fn read(pg: &LivePg, tursopg: &Connection) -> Types {
        Types {
            by_oid: stored_types(pg),
            our_oids: user_oids(pg, tursopg),
        }
    }

    pub(super) fn of(&self, oid: u32) -> &StoredType {
        &self.by_oid[&oid]
    }

    /// The oid in tursopg of the type or the label that has the oid `oid` in the server.
    pub(super) fn our_oid(&self, oid: u32) -> u32 {
        self.our_oids.get(&oid).copied().unwrap_or(oid)
    }
}

fn stored_types(pg: &LivePg) -> BTreeMap<u32, StoredType> {
    let sql = "
        SELECT t.oid, coalesce(base.typname, t.typname), coalesce(base.typtype, t.typtype) = 'e',
               t.typlen,
               CASE t.typalign WHEN 'c' THEN 1 WHEN 's' THEN 2 WHEN 'i' THEN 4 ELSE 8 END,
               t.typstorage <> 'p',
               t.typsubscript = 'array_subscript_handler'::regproc
        FROM pg_type t LEFT JOIN pg_type base ON base.oid = t.typbasetype";
    rows(pg, sql)
        .into_iter()
        .map(
            |[oid, base, is_enum, typlen, typalign, toastable, is_array_type]| {
                let stored_type = StoredType {
                    base,
                    is_enum: is_enum == "t",
                    typlen: typlen.parse().unwrap(),
                    typalign: typalign.parse().unwrap(),
                    toastable: toastable == "t",
                    is_array_type: is_array_type == "t",
                };
                (oid.parse().unwrap(), stored_type)
            },
        )
        .collect()
}

/// The oid in PostgreSQL and in tursopg of each user type and of each label of an enum.
fn user_oids(pg: &LivePg, tursopg: &Connection) -> BTreeMap<u32, u32> {
    let mut oids = BTreeMap::new();
    for name in user_types(pg) {
        let of_type = format!("SELECT '{name}'::regtype::oid");
        let of_labels = format!(
            "SELECT oid FROM pg_enum WHERE enumtypid = '{name}'::regtype ORDER BY enumsortorder"
        );
        for sql in [of_type, of_labels] {
            let theirs = rows(pg, &sql);
            let ours = tursopg.prepare(&sql).unwrap().run_collect_rows().unwrap();
            assert_eq!(theirs.len(), ours.len(), "{sql}");
            for ([theirs], ours) in theirs.into_iter().zip(ours) {
                let Value::Numeric(Numeric::Integer(ours)) = ours[0] else {
                    panic!("{:?} is not an oid", ours[0]);
                };
                oids.insert(theirs.parse().unwrap(), u32::try_from(ours).unwrap());
            }
        }
    }
    oids
}

/// The names of the enums and domains of the test.
fn user_types(pg: &LivePg) -> Vec<String> {
    // `pg_fixture` makes a schema for this test only.
    let sql = "
        SELECT typname FROM pg_type
        WHERE typnamespace = current_schema()::regnamespace AND typtype IN ('d', 'e')
        ORDER BY oid";
    rows(pg, sql).into_iter().map(|[name]| name).collect()
}

/// The bytes of the column of each row in the pages of the table `stored`, without the varlena
/// header, by the ctid of the row. None for a NULL.
pub(super) fn postgres_rows(pg: &LivePg, typlen: i16) -> BTreeMap<String, Option<Vec<u8>>> {
    // A row has a null bitmap (`t_bits`) when its only column is NULL.
    let sql = "
        SELECT i.t_ctid, i.t_bits IS NOT NULL, coalesce(encode(i.t_data, 'hex'), '')
        FROM generate_series(0, pg_relation_size('stored') / current_setting('block_size')::int - 1)
             AS block,
             public.heap_page_items(public.get_raw_page('stored', block::int)) AS i
        -- The page also has the rows that were removed.
        WHERE i.t_ctid IN (SELECT ctid FROM stored)";
    rows(pg, sql)
        .into_iter()
        .map(|[ctid, is_null, data]| {
            let data = hex::decode(data).unwrap();
            let bytes = match (is_null.as_str(), typlen) {
                ("t", _) => None,
                (_, -1) => Some(without_varlena_header(pg, data)),
                _ => Some(data),
            };
            (ctid, bytes)
        })
        .collect()
}

fn without_varlena_header(pg: &LivePg, bytes: Vec<u8>) -> Vec<u8> {
    match bytes[0] {
        1 => toasted(pg, &bytes),
        // A header of 1 byte, for a short value.
        header if header & 1 == 1 => {
            assert_eq!(usize::from(header >> 1), bytes.len());
            bytes[1..].to_vec()
        }
        _ => {
            let header = u32_at(&bytes, 0) as usize;
            assert_eq!(header, bytes.len() << 2, "a compressed value");
            bytes[4..].to_vec()
        }
    }
}

/// The value that the TOAST pointer `pointer` names: a header of 2 bytes and a `varatt_external`.
fn toasted(pg: &LivePg, pointer: &[u8]) -> Vec<u8> {
    let va_rawsize = u32_at(pointer, 2) as usize;
    let va_valueid = u32_at(pointer, 10);
    let va_toastrelid = u32_at(pointer, 14);
    let [table] = rows(pg, &format!("SELECT {va_toastrelid}::regclass")).remove(0);
    let chunks = format!(
        "SELECT encode(chunk_data, 'hex') FROM {table} WHERE chunk_id = {va_valueid}
         ORDER BY chunk_seq"
    );
    let bytes: Vec<u8> = rows(pg, &chunks)
        .into_iter()
        .flat_map(|[chunk]| hex::decode(chunk).unwrap())
        .collect();
    // The raw size counts a varlena header of 4 bytes.
    assert_eq!(va_rawsize, bytes.len() + 4, "a compressed value");
    bytes
}

/// The rows of a query with `N` columns that are never NULL.
pub(super) fn rows<const N: usize>(pg: &LivePg, sql: &str) -> Vec<[String; N]> {
    let rows = pg
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {}", error.message));
    rows.into_iter()
        .map(|row| {
            let row: Option<Vec<String>> = row.into_iter().collect();
            let row = row.unwrap_or_else(|| panic!("{sql}: a column is NULL"));
            row.try_into()
                .unwrap_or_else(|row: Vec<String>| panic!("{sql}: {} columns", row.len()))
        })
        .collect()
}
