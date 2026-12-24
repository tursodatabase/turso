//! The built-in rows of PostgreSQL's system catalogs: the types, functions,
//! operators, casts and the other objects that exist in every PostgreSQL
//! database before a user creates anything.
//!
//! Each of the 64 catalogs has a struct with its columns and a `static`
//! table of its built-in rows. Most catalogs have no built-in rows, and
//! their table is empty. A catalog whose rows an oid identifies has its
//! table in the order of that oid and a lookup by it:
//!
//! ```
//! use turso_pg_catalog::{PgProc, PgType};
//!
//! let timestamptz = PgType::by_oid(1184).unwrap();
//! assert_eq!(timestamptz.typname, "timestamptz");
//! let input = PgProc::by_oid(timestamptz.typinput).unwrap();
//! assert_eq!(input.proname, "timestamptz_in");
//! ```
//!
//! A column that refers to a row of another catalog holds that row's oid,
//! as in PostgreSQL. 0 means that it refers to nothing.
//!
//! Each struct also has `CREATE_SQL` and `INDEX_SQL`: the `CREATE TABLE`
//! and `CREATE INDEX` statements that store the catalog in a SQLite table.
//! Each catalog is a [`BuiltinCatalog`] with these statements and its built-in
//! rows, such as `PG_CAST_CATALOG` for `pg_cast`, and `BUILTIN_CATALOGS`
//! has all of them. The PostgreSQL frontend serves the rows of a built-in
//! table from memory before anything is stored. The documentation of `turso_pg_catalog_gen` gives the column
//! types and the value of each type.
//!
//! The tables are generated from `upstream/postgres.bki`, which
//! PostgreSQL's own build script produced, and from `upstream/initdb.bki`,
//! which has the rows of a cluster that PostgreSQL's `initdb` made, so the
//! rows and their oids are PostgreSQL's. `upstream/README.md` says where
//! the files come from and how to update them. A test fails when
//! `src/generated.rs` is not what the generator writes from those files.
//!
//! PostgreSQL refuses to drop an object that the system needs, which it
//! calls pinned. [`is_pinned_object`] says whether an object is pinned, and
//! [`BuiltinRows::is_pinned`] whether a built-in row belongs to a pinned
//! object. Both decide as `IsPinnedObject` of PostgreSQL does.
//!
//! These rows say what PostgreSQL has, not what Turso implements: `pg_proc`
//! lists every built-in function of PostgreSQL.
//!
//! `PG_STATISTIC` and `PG_REWRITE` are empty although PostgreSQL has rows
//! in them. The documentation of each says why.

/// The identifier of a row of a system catalog.
pub type Oid = u32;

// The generated file has one row per line, which rustfmt would split.
#[rustfmt::skip]
mod generated;
mod builtin_catalog;
mod builtin_rows;
#[cfg(test)]
mod cell;
// The generated file has one constant per line, which rustfmt would split.
#[rustfmt::skip]
pub mod errcodes;
mod float_out;
mod pinned;
mod stored_row;
mod text_out;

pub use builtin_catalog::{
    column_position, BuiltinCatalog, BuiltinRows, CatalogTable, ObjectCatalog, RowObject, RowSink,
};
pub use float_out::{float4_text, float8_text, float_numeric_text, printf_g};
pub use generated::*;
pub use pinned::PinRule;
pub use stored_row::{StoredRow, StoredValue};
pub use text_out::push_array;

/// The oid of the schema pg_catalog in `pg_namespace`.
pub const PG_CATALOG_NAMESPACE: Oid = 11;

/// The `pg_database` oid of the session's database. A tursopg file holds one database:
/// the built-in `postgres` row, renamed to the database's name.
pub const MY_DATABASE_ID: Oid = 5;

impl PgType {
    /// The built-in row with this key in pg_type_typname_nsp_index.
    pub fn by_name(namespace: Oid, name: &str) -> Option<&'static Self> {
        use std::collections::HashMap;
        use std::sync::LazyLock;
        type Names = HashMap<&'static str, &'static PgType>;
        static INDEX: LazyLock<HashMap<Oid, Names>> = LazyLock::new(|| {
            let mut index = HashMap::<Oid, Names>::new();
            for row in &PG_TYPE {
                let names = index.entry(row.typnamespace).or_default();
                assert!(names.insert(row.typname, row).is_none());
            }
            index
        });
        INDEX.get(&namespace)?.get(name).copied()
    }
}

/// The SQL body text of a built-in function. None when it has no `prosqlbody`.
pub fn sql_body_text(function: Oid) -> Option<&'static str> {
    PG_PROC_SQL_BODIES
        .binary_search_by_key(&function, |(oid, _)| *oid)
        .ok()
        .map(|position| PG_PROC_SQL_BODIES[position].1)
}

/// Whether the object with the oid `oid` in the catalog with the oid
/// `catalog` is pinned: PostgreSQL refuses to drop it, because the system
/// needs it. This is `IsPinnedObject` of PostgreSQL.
///
/// ```
/// use turso_pg_catalog::{is_pinned_object, CatalogTable, PgNamespace, PG_PUBLIC_NAMESPACE};
///
/// let pg_catalog = PgNamespace::by_oid(11).unwrap();
/// assert!(is_pinned_object(PgNamespace::OID, pg_catalog.oid));
/// assert!(!is_pinned_object(PgNamespace::OID, PG_PUBLIC_NAMESPACE));
/// ```
pub const fn is_pinned_object(catalog: Oid, oid: Oid) -> bool {
    PIN_RULE.is_pinned(catalog, oid)
}

/// Whether a statement may write a row that belongs to the object with the
/// oid `oid` in the catalog with the oid `catalog`: insert it, delete it or
/// replace it.
///
/// A row of a pinned object is not written. A row of an object with an oid
/// from [`FIRST_GENBKI_OBJECT_ID`] up to [`FIRST_NORMAL_OBJECT_ID`] is not
/// written either: each release of PostgreSQL gives these oids again, so
/// the oid can be that of another object in a later release, and a record
/// that says the row is deleted would then hide that object. A smaller oid
/// is written by hand in PostgreSQL and stays the oid of its object. A
/// larger one is the oid of an object that a statement created.
///
/// ```
/// use turso_pg_catalog::{is_writable_object, CatalogTable, PgNamespace, PG_PUBLIC_NAMESPACE};
///
/// assert!(is_writable_object(PgNamespace::OID, PG_PUBLIC_NAMESPACE));
/// assert!(is_writable_object(PgNamespace::OID, 16384));
/// // pg_catalog is pinned.
/// assert!(!is_writable_object(PgNamespace::OID, 11));
/// // information_schema is not pinned, and its oid is that of one release.
/// assert!(!is_writable_object(PgNamespace::OID, 13293));
/// ```
pub const fn is_writable_object(catalog: Oid, oid: Oid) -> bool {
    let oid_of_one_release = FIRST_GENBKI_OBJECT_ID <= oid && oid < FIRST_NORMAL_OBJECT_ID;
    !is_pinned_object(catalog, oid) && !oid_of_one_release
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cell::Cell;

    const UPSTREAM: turso_pg_catalog_gen::Upstream = turso_pg_catalog_gen::Upstream {
        bki: include_str!("../upstream/postgres.bki"),
        system_functions: include_str!("../upstream/system_functions.sql"),
        initdb: include_str!("../upstream/initdb.bki"),
        pin_oids: include_str!("../upstream/pin_oids.h"),
    };

    #[test]
    fn the_generated_file_is_what_the_generator_writes() {
        let expected = turso_pg_catalog_gen::generate(&UPSTREAM).unwrap();
        assert!(
            expected == include_str!("generated.rs"),
            "src/generated.rs is out of date: run `cargo run -p turso_pg_catalog_gen`"
        );
    }

    #[test]
    fn the_error_codes_are_what_the_generator_writes() {
        let expected = turso_pg_catalog_gen::errcodes::generate(
            include_str!("../upstream/errcodes.txt"),
            include_str!("../raised-errcodes.txt"),
        )
        .unwrap();
        assert!(
            expected == include_str!("errcodes.rs"),
            "src/errcodes.rs is out of date: run `cargo run -p turso_pg_catalog_gen`"
        );
    }

    /// The names of the rows of `catalog` that are not pinned. The name of
    /// a row is the text of its column `column`.
    fn unpinned(catalog: &BuiltinCatalog, column: usize) -> Vec<String> {
        (0..catalog.rows.len())
            .filter(|&index| !catalog.rows.is_pinned(index))
            .map(|index| {
                let mut cells = Vec::new();
                catalog.rows.row(index, &mut cells);
                match &cells[column] {
                    Cell::Text(text) => text.clone(),
                    other => panic!("the column {column} of {} is {other:?}", catalog.name),
                }
            })
            .collect()
    }

    #[test]
    fn a_row_is_pinned_as_postgresql_decides() {
        // `DROP SCHEMA public` and `DROP SCHEMA information_schema CASCADE`
        // work in PostgreSQL, and `DROP SCHEMA pg_catalog` fails with
        // "cannot drop schema pg_catalog because it is required by the
        // database system".
        assert_eq!(
            unpinned(&PG_NAMESPACE_CATALOG, 1),
            ["public", "information_schema"]
        );
        // `DROP EXTENSION plpgsql` works, and so does the drop of the
        // language after it. The other languages are pinned.
        assert_eq!(unpinned(&PG_LANGUAGE_CATALOG, 1), ["plpgsql"]);
        assert_eq!(unpinned(&PG_EXTENSION_CATALOG, 1), ["plpgsql"]);
        // No database is pinned.
        assert_eq!(
            unpinned(&PG_DATABASE_CATALOG, 1),
            ["template1", "template0", "postgres"]
        );
        // A type, a function and an operator of the bootstrap are pinned.
        assert!(unpinned(&PG_OPERATOR_CATALOG, 1).is_empty());
        assert!(unpinned(&PG_CAST_CATALOG, 5).is_empty());

        assert!(is_pinned_object(PgType::OID, 16));
        assert!(!is_pinned_object(PgType::OID, FIRST_UNPINNED_OBJECT_ID));
        assert!(!is_pinned_object(PgClass::OID, FIRST_NORMAL_OBJECT_ID));
    }

    #[test]
    fn a_catalog_names_the_columns_of_the_object_of_a_row() {
        assert_eq!(
            PgNamespace::OBJECT,
            Some(RowObject {
                catalog: ObjectCatalog::Fixed(PgNamespace::OID),
                oid_column: 0
            })
        );
        // objoid is the first column of pg_description, and classoid the
        // second one.
        assert_eq!(
            PgDescription::OBJECT,
            Some(RowObject {
                catalog: ObjectCatalog::Column(1),
                oid_column: 0
            })
        );
        assert_eq!(
            PgAttribute::OBJECT,
            Some(RowObject {
                catalog: ObjectCatalog::Fixed(PgClass::OID),
                oid_column: 0
            })
        );
        // A catalog without rows and without oid, which has no object yet.
        assert_eq!(PgInherits::OBJECT, None);
    }

    /// The built-in rows that a statement may write are few, and each has
    /// an oid that PostgreSQL writes by hand.
    #[test]
    fn the_writable_built_in_rows_are_those_of_public_and_of_the_databases() {
        let writable = |catalog: &BuiltinCatalog, object: RowObject| {
            catalog_rows(catalog)
                .into_iter()
                .filter(|row| {
                    let oid =
                        |position: usize| Oid::try_from(row[position].as_int().unwrap()).unwrap();
                    let class = match object.catalog {
                        ObjectCatalog::Fixed(class) => class,
                        ObjectCatalog::Column(position) => oid(position),
                    };
                    is_writable_object(class, oid(object.oid_column))
                })
                .count()
        };
        assert_eq!(
            writable(&PG_NAMESPACE_CATALOG, PgNamespace::OBJECT.unwrap()),
            1
        );
        assert_eq!(
            writable(&PG_DESCRIPTION_CATALOG, PgDescription::OBJECT.unwrap()),
            1
        );
        assert_eq!(
            writable(&PG_INIT_PRIVS_CATALOG, PgInitPrivs::OBJECT.unwrap()),
            1
        );
        assert_eq!(
            writable(&PG_DATABASE_CATALOG, PgDatabase::OBJECT.unwrap()),
            3
        );
        assert_eq!(writable(&PG_CLASS_CATALOG, PgClass::OBJECT.unwrap()), 0);
        assert_eq!(writable(&PG_PROC_CATALOG, PgProc::OBJECT.unwrap()), 0);
    }

    #[test]
    fn a_row_without_an_oid_is_pinned_when_its_object_is() {
        let description = |objoid, classoid| {
            let position = PG_DESCRIPTION
                .iter()
                .position(|row| {
                    row.objoid == objoid && row.classoid == classoid && row.objsubid == 0
                })
                .unwrap();
            (
                PG_DESCRIPTION[position].description,
                PG_DESCRIPTION_CATALOG.rows.is_pinned(position),
            )
        };
        assert_eq!(
            description(PG_PUBLIC_NAMESPACE, PgNamespace::OID),
            ("standard public schema", false)
        );
        assert_eq!(
            description(11, PgNamespace::OID),
            ("system catalog schema", true)
        );
        // The type with the oid of public is pinned: the rule names public
        // by its catalog and its oid.
        assert!(is_pinned_object(PgType::OID, PG_PUBLIC_NAMESPACE));

        // A column is pinned when its relation is: pg_class is, and a view
        // of information_schema is not.
        let columns = |pinned| {
            (0..PG_ATTRIBUTE.len())
                .filter(|&index| PG_ATTRIBUTE_CATALOG.rows.is_pinned(index) == pinned)
                .map(|index| PG_ATTRIBUTE[index].attrelid)
                .collect::<std::collections::BTreeSet<Oid>>()
        };
        assert!(columns(true).contains(&PgClass::OID));
        assert!(columns(true).iter().all(|relation| *relation < 12000));
        assert!(columns(false).iter().all(|relation| *relation >= 12000));
        assert!(!columns(false).is_empty());

        // PostgreSQL records the dependencies of the objects that are not
        // pinned, and no other.
        assert_eq!(PG_DEPEND.len(), 1725);
        assert!((0..PG_DEPEND.len()).all(|index| !PG_DEPEND_CATALOG.rows.is_pinned(index)));
    }

    /// Every built-in row has an object, so `is_pinned` answers for it.
    #[test]
    fn each_built_in_row_is_pinned_or_not() {
        let unpinned: usize = BUILTIN_CATALOGS
            .iter()
            .map(|catalog| {
                (0..catalog.rows.len())
                    .filter(|&index| !catalog.rows.is_pinned(index))
                    .count()
            })
            .sum();
        let rows: usize = BUILTIN_CATALOGS
            .iter()
            .map(|catalog| catalog.rows.len())
            .sum();
        assert_eq!((rows, unpinned), (20164, 6287));
    }

    #[test]
    fn type_names_are_local_to_a_namespace() {
        for ty in &PG_TYPE {
            let found = PgType::by_name(ty.typnamespace, ty.typname).unwrap();
            assert_eq!(found.oid, ty.oid);
        }
        assert!(PgType::by_name(PG_CATALOG_NAMESPACE, "sql_identifier").is_none());
    }

    #[test]
    fn known_rows_have_the_oids_of_postgresql() {
        let bool_type = PgType::by_oid(16).unwrap();
        assert_eq!(bool_type.typname, "bool");
        assert_eq!(bool_type.typarray, 1000);
        assert_eq!(
            PgProc::by_oid(bool_type.typinput).unwrap().proname,
            "boolin"
        );

        // genbki.pl makes the array type from the `array_type_oid` of bool.
        let bool_array = PgType::by_oid(1000).unwrap();
        assert_eq!(bool_array.typname, "_bool");
        assert_eq!(bool_array.typelem, 16);
        assert_eq!(bool_array.typcategory, 'A');

        let timestamptz = PgType::by_oid(1184).unwrap();
        assert_eq!(timestamptz.typcategory, 'D');
        assert!(timestamptz.typispreferred);

        let int4_eq = PG_OPERATOR
            .iter()
            .find(|op| op.oprname == "=" && op.oprleft == 23 && op.oprright == 23)
            .unwrap();
        assert_eq!(int4_eq.oid, 96);
        assert_eq!(PgProc::by_oid(int4_eq.oprcode).unwrap().proname, "int4eq");

        let int8_to_int2 = PG_CAST
            .iter()
            .find(|cast| cast.castsource == 20 && cast.casttarget == 21)
            .unwrap();
        assert_eq!(int8_to_int2.castcontext, 'a');
        let function = PgProc::by_oid(int8_to_int2.castfunc).unwrap();
        assert_eq!(function.proname, "int2");
        assert_eq!(function.proargtypes, [20]);
    }

    #[test]
    fn a_catalog_has_the_sql_of_a_sqlite_table() {
        assert_eq!(
            PgCast::CREATE_SQL,
            "CREATE TABLE pg_cast(oid INTEGER PRIMARY KEY, castsource INTEGER NOT NULL, \
             casttarget INTEGER NOT NULL, castfunc INTEGER NOT NULL, \
             castcontext TEXT NOT NULL, castmethod TEXT NOT NULL) STRICT"
        );
        assert_eq!(
            PgCast::INDEX_SQL,
            ["CREATE UNIQUE INDEX pg_cast_source_target_index ON pg_cast(castsource, casttarget)"]
        );
        // pg_depend has no oid and two indexes that are not unique.
        assert_eq!(
            PgDepend::INDEX_SQL,
            [
                "CREATE INDEX pg_depend_depender_index ON pg_depend(classid, objid, objsubid)",
                "CREATE INDEX pg_depend_reference_index ON pg_depend(refclassid, refobjid, refobjsubid)",
            ]
        );
        assert!(
            PgDepend::CREATE_SQL.starts_with("CREATE TABLE pg_depend(classid INTEGER NOT NULL,")
        );
        // pg_proc has the unique index on its name and argument types.
        assert_eq!(
            PgProc::INDEX_SQL,
            ["CREATE UNIQUE INDEX pg_proc_proname_args_nsp_index ON pg_proc(proname, proargtypes, pronamespace)"]
        );
    }

    /// The value of `value` in the form of the generator.
    fn sql_value(value: &Cell) -> turso_pg_catalog_gen::SqlValue {
        use turso_pg_catalog_gen::SqlValue;
        match value {
            Cell::Null => SqlValue::Null,
            Cell::Integer(integer) => SqlValue::Integer(*integer),
            Cell::Real(real) => SqlValue::Real(*real),
            Cell::Text(text) => SqlValue::Text(text.clone()),
        }
    }

    /// The built-in rows of `table`, as they write themselves.
    fn catalog_rows(table: &BuiltinCatalog) -> Vec<Vec<Cell>> {
        (0..table.rows.len())
            .map(|index| {
                let mut row = Vec::new();
                table.rows.row(index, &mut row);
                row
            })
            .collect()
    }

    #[test]
    fn each_catalog_is_a_builtin_catalog_with_its_sql() {
        assert_eq!(BUILTIN_CATALOGS.len(), 64);
        let proc = BUILTIN_CATALOGS
            .iter()
            .find(|table| table.name == "pg_proc")
            .unwrap();
        assert_eq!(proc.columns, PgProc::COLUMNS);
        assert_eq!(proc.create_sql, PgProc::CREATE_SQL);
        assert_eq!(proc.index_sql, PgProc::INDEX_SQL);
        assert_eq!(proc.rows.len(), PG_PROC.len());
        for table in &BUILTIN_CATALOGS {
            assert!(
                table
                    .create_sql
                    .starts_with(&format!("CREATE TABLE {}(", table.name)),
                "{}",
                table.name
            );
        }
    }

    /// The built-in rows write the values that the generator computes the versions
    /// from, for every row of every catalog.
    #[test]
    fn each_catalog_writes_the_values_of_the_generator() {
        let expected = turso_pg_catalog_gen::builtin_values(&UPSTREAM).unwrap();
        assert_eq!(expected.len(), BUILTIN_CATALOGS.len());
        for ((name, expected_rows), table) in expected.iter().zip(&BUILTIN_CATALOGS) {
            assert_eq!(name, table.name);
            let rows: Vec<Vec<_>> = catalog_rows(table)
                .iter()
                .map(|row| row.iter().map(sql_value).collect())
                .collect();
            assert_eq!(&rows, expected_rows, "{name}");
        }
    }

    /// A built-in row has one value for each column, and a
    /// catalog whose key is its `oid` has its rows in oid order.
    #[test]
    fn each_builtin_row_fits_the_table() {
        let mut oid_catalogs = 0;
        for table in &BUILTIN_CATALOGS {
            let columns = table.columns;
            let oid_is_key = columns[0].0 == "oid" && table.rows.key_columns() == [0];
            if oid_is_key {
                oid_catalogs += 1;
            }
            let mut previous_oid = None;
            for (index, row) in catalog_rows(table).iter().enumerate() {
                assert_eq!(row.len(), columns.len(), "{} row {index}", table.name);
                if oid_is_key {
                    let oid = row[0].as_int().unwrap();
                    assert!(previous_oid < Some(oid), "{} is in oid order", table.name);
                    previous_oid = Some(oid);
                }
            }
        }
        assert_eq!(oid_catalogs, 42);
    }

    /// A lookup by the key of a row finds that row and no other, in every
    /// catalog whose rows have a key.
    #[test]
    fn a_lookup_by_key_finds_each_row() {
        let mut keyed = 0;
        for table in &BUILTIN_CATALOGS {
            let key_columns = table.rows.key_columns();
            if key_columns.is_empty() {
                continue;
            }
            keyed += 1;
            for (index, row) in catalog_rows(table).iter().enumerate() {
                let key: Vec<i64> = key_columns
                    .iter()
                    .map(|&column| row[column].as_int().unwrap())
                    .collect();
                assert_eq!(
                    table.rows.key_range(&key),
                    index..index + 1,
                    "{}",
                    table.name
                );
                assert!(
                    table.rows.key_range(&key[..1]).contains(&index),
                    "{}",
                    table.name
                );
            }
        }
        assert!(keyed > 42, "{keyed} catalogs have a key");
    }

    #[test]
    fn a_catalog_table_has_the_sql_and_the_rows_of_its_catalog() {
        fn check<C: CatalogTable>(builtin: &BuiltinCatalog) {
            assert_eq!(C::NAME, builtin.name);
            assert_eq!(C::CREATE_SQL, builtin.create_sql);
            assert_eq!(C::INDEX_SQL, builtin.index_sql);
            assert_eq!(C::ROWS.len(), builtin.rows.len());
        }
        check::<PgDescription>(&PG_DESCRIPTION_CATALOG);
        check::<PgCollation>(&PG_COLLATION_CATALOG);
        assert_eq!(PgDescription::OID, 2609);
        assert_eq!(<PgCollation as CatalogTable>::OID, 3456);
        assert_eq!(PgDescription::ROWS.key_columns(), [0, 1, 2]);
        assert_eq!(PgDescription::ROWS.key_range(&[2200, 2615, 0]).len(), 1);
    }

    fn stored(cell: &Cell) -> StoredValue<'_> {
        match cell {
            Cell::Null => StoredValue::Null,
            Cell::Integer(integer) => StoredValue::Integer(*integer),
            Cell::Real(real) => StoredValue::Real(*real),
            Cell::Text(text) => StoredValue::Text(text),
        }
    }

    /// The number of the built-in rows of the catalog `$row` that
    /// `from_values` reads from their values. `$same` tells whether the row
    /// that was read is the built-in row. A row that was read writes the
    /// values of the built-in row.
    macro_rules! rows_read_back {
        ($row:ident, $table:ident, $catalog:ident, $same:expr) => {{
            let mut read = 0;
            for (index, builtin) in $table.iter().enumerate() {
                let mut cells = Vec::new();
                $catalog.rows.row(index, &mut cells);
                let values: Vec<StoredValue> = cells.iter().map(stored).collect();
                // A row with a list is not read: see `from_values`.
                let Some(row) = $row::from_values(&values) else {
                    continue;
                };
                read += 1;
                assert!($same(&row, builtin), "{builtin:?}");
                let mut written = Vec::new();
                row.write_values(&mut written);
                assert_eq!(written, cells, "{builtin:?}");
            }
            read
        }};
    }

    /// Each catalog has the same code for a stored row: with texts, without
    /// texts, with a `float4`, and with a list in each row.
    #[test]
    fn a_stored_row_reads_back_the_values_that_it_writes() {
        let read = rows_read_back!(
            PgType,
            PG_TYPE,
            PG_TYPE_CATALOG,
            |row: &PgType<String>, builtin: &PgType| {
                // A stored row cannot hold an aclitem[].
                builtin.typacl.is_none() && row.as_ref() == *builtin
            }
        );
        assert!(read > 600, "{read} rows were read");
        let read = rows_read_back!(
            PgClass,
            PG_CLASS,
            PG_CLASS_CATALOG,
            |row: &PgClass<String>, builtin: &PgClass| {
                builtin.relacl.is_none() && row.as_ref() == *builtin
            }
        );
        assert!(read > 100, "{read} rows were read");
        // `pg_depend` has no text, so its struct has one form.
        let read = rows_read_back!(
            PgDepend,
            PG_DEPEND,
            PG_DEPEND_CATALOG,
            |row: &PgDepend, builtin: &PgDepend| row == builtin
        );
        assert_eq!(read, PG_DEPEND.len());
        let read = rows_read_back!(
            PgAm,
            PG_AM,
            PG_AM_CATALOG,
            |row: &PgAm<String>, builtin: &PgAm| row.as_ref() == *builtin
        );
        assert_eq!(read, PG_AM.len());
        // `proargtypes` is a list that is NOT NULL.
        let read = rows_read_back!(
            PgProc,
            PG_PROC,
            PG_PROC_CATALOG,
            |_: &PgProc<String>, _: &PgProc| false
        );
        assert_eq!(read, 0);

        assert_eq!(PgType::from_values(&[StoredValue::Integer(16)]), None);
        assert_eq!(
            column_position(PgType::COLUMNS, "typname"),
            1,
            "the position of a column"
        );
    }

    #[test]
    fn known_builtin_rows_have_their_values() {
        let table = |name: &str| BUILTIN_CATALOGS.iter().find(|t| t.name == name).unwrap();
        let row = |name: &str, oid: i64| {
            let table = table(name);
            let mut row = Vec::new();
            table.rows.row(table.rows.key_range(&[oid]).start, &mut row);
            row
        };
        let text = |text: &str| Cell::text(text);
        let int = Cell::Integer;

        let bool_type = row("pg_type", 16);
        assert_eq!(bool_type[1], text("bool"));
        // typbyval is a bool, typcategory a "char" and typinput a regproc.
        let column = |name: &str, column: &str| {
            table(name)
                .columns
                .iter()
                .position(|(c, _)| *c == column)
                .unwrap()
        };
        assert_eq!(bool_type[column("pg_type", "typbyval")], int(1));
        assert_eq!(bool_type[column("pg_type", "typcategory")], text("B"));
        assert_eq!(bool_type[column("pg_type", "typinput")], int(1242));
        assert_eq!(bool_type[column("pg_type", "typacl")], Cell::Null);

        assert_eq!(
            row("pg_cast", 10000),
            [int(10000), int(20), int(21), int(714), text("a"), text("f")]
        );

        // regexp_replace(text, text, text): an oidvector and an array.
        let regexp_replace = row("pg_proc", 2284);
        assert_eq!(
            regexp_replace[column("pg_proc", "proargtypes")],
            text("25 25 25")
        );
        assert_eq!(
            regexp_replace[column("pg_proc", "proargnames")],
            text("{string,pattern,replacement}")
        );
        assert_eq!(
            regexp_replace[column("pg_proc", "procost")],
            Cell::Real(1.0)
        );
        // A function without arguments has an empty oidvector.
        let now = row("pg_proc", 1299);
        assert_eq!(now[column("pg_proc", "proname")], text("now"));
        assert_eq!(now[column("pg_proc", "proargtypes")], text(""));

        // int4 = int4.
        let int4_eq = row("pg_operator", 96);
        assert_eq!(int4_eq[column("pg_operator", "oprname")], text("="));
        assert_eq!(int4_eq[column("pg_operator", "oprleft")], int(23));
        assert_eq!(int4_eq[column("pg_operator", "oprcode")], int(65));
    }

    #[test]
    fn a_function_with_defaults_has_them() {
        let make_interval = PgProc::by_oid(3464).unwrap();
        assert_eq!(make_interval.proname, "make_interval");
        assert_eq!(make_interval.pronargdefaults, 7);
        assert_eq!(make_interval.proargdefaults, Some("0, 0, 0, 0, 0, 0, 0.0"));
        assert_eq!(PgProc::by_oid(1299).unwrap().proargdefaults, None);
    }

    #[test]
    fn an_array_element_has_no_spaces_around_it() {
        // The file writes the names as '{string, pattern, replacement}'.
        let regexp_replace = PgProc::by_oid(2284).unwrap();
        assert_eq!(regexp_replace.proname, "regexp_replace");
        assert_eq!(
            regexp_replace.proargnames,
            Some(&["string", "pattern", "replacement"][..])
        );
    }

    #[test]
    fn a_symbol_of_the_file_has_the_value_of_a_64_bit_build() {
        // The file says NAMEDATALEN for the length of `name`.
        assert_eq!(PgType::by_oid(19).unwrap().typlen, 64);
    }

    #[test]
    fn a_catalog_outside_the_type_system_has_its_rows() {
        // The file says POSTGRES for the name of the role that owns each
        // built-in object.
        let owner = PgAuthid::by_oid(PgType::by_oid(16).unwrap().typowner).unwrap();
        assert_eq!(owner.rolname, "postgres");
        assert!(owner.rolsuper);

        // 1247 is the oid of pg_type itself.
        let comment = PG_DESCRIPTION
            .iter()
            .find(|row| row.objoid == 16 && row.classoid == 1247)
            .unwrap();
        assert_eq!(comment.description, "boolean, format 't'/'f'");
    }

    #[test]
    fn a_catalog_whose_rows_are_left_out_is_empty() {
        assert!(PG_STATISTIC.is_empty());
        assert!(PG_REWRITE.is_empty());
    }

    #[test]
    fn the_rows_are_those_of_a_database_that_initdb_made() {
        // The bootstrap has rows for only four catalogs in pg_class.
        // `initdb` makes the rows of the other catalogs, of their indexes
        // and of the system views.
        assert_eq!(PgClass::by_oid(1259).unwrap().relname, "pg_class");
        assert_eq!(PgClass::by_oid(2615).unwrap().relname, "pg_namespace");
        assert!(PG_ATTRIBUTE
            .iter()
            .any(|column| column.attrelid == 2615 && column.attname == "nspname"));
        // `initdb` grants the privileges on public and creates
        // information_schema after the bootstrap.
        assert!(PgNamespace::by_oid(2200).unwrap().nspacl.is_some());
        assert!(PG_NAMESPACE
            .iter()
            .any(|schema| schema.nspname == "information_schema"));
        assert_eq!(PG_DATABASE.len(), 3);
    }

    #[test]
    fn a_missing_key_finds_no_row() {
        assert_eq!(PgType::by_oid(0), None);
        assert_eq!(PgType::by_oid(16384), None);
    }

    /// The oids that a column may hold: those of the rows of the catalog
    /// it refers to, and 0 for no row.
    fn oids_or_zero(oids: impl Iterator<Item = Oid>) -> std::collections::HashSet<Oid> {
        oids.chain([0]).collect()
    }

    #[test]
    fn every_reference_names_a_row_that_exists() {
        let types = oids_or_zero(PG_TYPE.iter().map(|row| row.oid));
        let procs = oids_or_zero(PG_PROC.iter().map(|row| row.oid));
        let operators = oids_or_zero(PG_OPERATOR.iter().map(|row| row.oid));
        let classes = oids_or_zero(PG_OPCLASS.iter().map(|row| row.oid));
        let methods = oids_or_zero(PG_AM.iter().map(|row| row.oid));
        let namespaces = oids_or_zero(PG_NAMESPACE.iter().map(|row| row.oid));
        let collations = oids_or_zero(PG_COLLATION.iter().map(|row| row.oid));
        let languages = oids_or_zero(PG_LANGUAGE.iter().map(|row| row.oid));

        for row in &PG_TYPE {
            assert!(namespaces.contains(&row.typnamespace), "{row:?}");
            assert!(types.contains(&row.typelem), "{row:?}");
            assert!(types.contains(&row.typarray), "{row:?}");
            assert!(types.contains(&row.typbasetype), "{row:?}");
            assert!(collations.contains(&row.typcollation), "{row:?}");
            for function in [
                row.typinput,
                row.typoutput,
                row.typreceive,
                row.typsend,
                row.typmodin,
                row.typmodout,
                row.typanalyze,
                row.typsubscript,
            ] {
                assert!(procs.contains(&function), "{row:?}");
            }
        }
        for row in &PG_PROC {
            assert!(namespaces.contains(&row.pronamespace), "{row:?}");
            assert!(languages.contains(&row.prolang), "{row:?}");
            assert!(types.contains(&row.prorettype), "{row:?}");
            assert!(types.contains(&row.provariadic), "{row:?}");
            assert!(procs.contains(&row.prosupport), "{row:?}");
            assert_eq!(
                usize::try_from(row.pronargs).unwrap(),
                row.proargtypes.len()
            );
            for argument in row
                .proargtypes
                .iter()
                .chain(row.proallargtypes.unwrap_or(&[]))
            {
                assert!(types.contains(argument), "{row:?}");
            }
        }
        for row in &PG_AGGREGATE {
            assert!(PgProc::by_oid(row.aggfnoid).is_some(), "{row:?}");
            assert!(procs.contains(&row.aggtransfn), "{row:?}");
            assert!(procs.contains(&row.aggfinalfn), "{row:?}");
            assert!(types.contains(&row.aggtranstype), "{row:?}");
            assert!(operators.contains(&row.aggsortop), "{row:?}");
        }
        for row in &PG_OPERATOR {
            assert!(namespaces.contains(&row.oprnamespace), "{row:?}");
            assert!(types.contains(&row.oprleft), "{row:?}");
            assert!(types.contains(&row.oprright), "{row:?}");
            assert!(types.contains(&row.oprresult), "{row:?}");
            assert!(operators.contains(&row.oprcom), "{row:?}");
            assert!(operators.contains(&row.oprnegate), "{row:?}");
            assert!(procs.contains(&row.oprcode), "{row:?}");
        }
        for row in &PG_CAST {
            assert!(PgType::by_oid(row.castsource).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.casttarget).is_some(), "{row:?}");
            assert!(procs.contains(&row.castfunc), "{row:?}");
        }
        for row in &PG_RANGE {
            assert!(PgType::by_oid(row.rngtypid).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.rngsubtype).is_some(), "{row:?}");
            assert!(classes.contains(&row.rngsubopc), "{row:?}");
        }
        for row in &PG_OPFAMILY {
            assert!(methods.contains(&row.opfmethod), "{row:?}");
        }
        for row in &PG_OPCLASS {
            assert!(methods.contains(&row.opcmethod), "{row:?}");
            assert!(PgOpfamily::by_oid(row.opcfamily).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.opcintype).is_some(), "{row:?}");
            assert!(types.contains(&row.opckeytype), "{row:?}");
        }
        for row in &PG_AMOP {
            assert!(PgOpfamily::by_oid(row.amopfamily).is_some(), "{row:?}");
            assert!(PgOperator::by_oid(row.amopopr).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.amoplefttype).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.amoprighttype).is_some(), "{row:?}");
            assert!(methods.contains(&row.amopmethod), "{row:?}");
        }
        for row in &PG_AMPROC {
            assert!(PgOpfamily::by_oid(row.amprocfamily).is_some(), "{row:?}");
            assert!(PgProc::by_oid(row.amproc).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.amproclefttype).is_some(), "{row:?}");
            assert!(PgType::by_oid(row.amprocrighttype).is_some(), "{row:?}");
        }
    }
}
