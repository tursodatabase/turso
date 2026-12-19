//! Comments, PostgreSQL's `pg_description` catalog.
//!
//! A row names its object as PostgreSQL does: `objoid` is the oid of the
//! object, `classoid` the oid of the catalog that lists it, and `objsubid`
//! the number of a column, 0 for the object itself. Relations, their columns,
//! schemas, functions and extensions have comments. `COMMENT ON` any other kind of object is
//! refused.
//!
//! `pg_description` is a catalog table (see [`crate::catalog_table`]): a
//! stored table `pg_description`, which holds what statements wrote, with
//! an overlay of the same name that returns the built-in comments of
//! PostgreSQL, which are in the binary, and the stored rows. `COMMENT ON`
//! writes stored rows with statements of the engine in the user's
//! transaction. A statement that drops a relation, a column or a
//! function deletes its comments in its own bytecode, and one that drops a schema is
//! followed by an engine statement that does.
//!
//! A statement changes the built-in comment of the schema `public` alone:
//! `COMMENT ON` another built-in object is refused. Objects that users
//! create have oids from `FirstNormalObjectId` on, so their comments never
//! have the key of a built-in comment.

use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::{RelationKind, Schema};
use turso_core::{
    CmpInsFlags, CollationSeq, Connection, Insn, LimboError, ProgramBuilder, Result, Value,
    MAIN_DB_ID,
};
use turso_pg_parser::errcodes::{
    ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_TABLE,
    ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::translator::{is_catalog_table_name, PgCommentObject, PgCommentOnStmt};

/// The oids of the catalog tables whose objects can have a comment, such as pg_class.
const PG_CLASS_OID: i64 = <turso_pg_catalog::PgClass as turso_pg_catalog::CatalogTable>::OID as i64;
const PG_NAMESPACE_OID: i64 =
    <turso_pg_catalog::PgNamespace as turso_pg_catalog::CatalogTable>::OID as i64;
const PG_PROC_OID: i64 = <turso_pg_catalog::PgProc as turso_pg_catalog::CatalogTable>::OID as i64;
const PG_EXTENSION_OID: i64 =
    <turso_pg_catalog::PgExtension as turso_pg_catalog::CatalogTable>::OID as i64;

use crate::attributes::AttrNumber;
use crate::catalog_table::Catalog;
use crate::catalog_writer::CatalogWriter;
use crate::classes::{class_catalog, RelationClass};
use crate::error::{not_supported, sqlstate_error};
use crate::namespace::acl::check_schema_usage;
use crate::namespace::namespace_oid;
use crate::roles::schema_roles;
use crate::session::relation_lookup_namespaces;

const OBJOID_COLUMN: usize = 0;
const CLASSOID_COLUMN: usize = 1;
const OBJSUBID_COLUMN: usize = 2;
const DESCRIPTION_COLUMN: usize = 3;

/// The catalog table `pg_description`.
fn descriptions() -> &'static Catalog {
    crate::catalog_table::catalog::<turso_pg_catalog::PgDescription>()
}

/// The engine statements that `stmt` runs: they delete the comment of its
/// object, and insert the new one.
pub(crate) fn comment_statements(
    conn: &Arc<Connection>,
    stmt: &PgCommentOnStmt,
) -> Result<Vec<String>> {
    let object = described_object(conn, &stmt.object)?;
    let key = object.key();
    // PostgreSQL stores a comment on a pinned object. The overlay of the
    // catalog writes no row of one.
    if !descriptions().is_writable(&key) {
        return Err(not_supported("COMMENT ON a built-in object"));
    }
    let mut statements = descriptions().delete_statements(&key)?;
    if let Some(comment) = &stmt.comment {
        statements.extend(descriptions().insert_statements(&[
            Value::from_i64(object.objoid),
            Value::from_i64(object.classoid),
            Value::from_i64(object.objsubid),
            Value::from_text(comment.clone()),
        ])?);
    }
    Ok(statements)
}

/// The engine statements that remove the comment of the schema `namespace`
/// of `schema`, which the running statement drops.
///
/// The built-in comment of `public` goes too: the statements write its
/// tombstone.
///
/// A database without the stored table has no stored comments, and the
/// statements are none. Only an open outside the frontend's own open path,
/// such as a core-level open in a test, gives such a database.
pub(crate) fn delete_schema_comment_statements(
    schema: &Schema,
    namespace: NamespaceId,
) -> Result<Vec<String>> {
    if schema
        .get_btree_table(NamespaceId::ROOT, descriptions().name())
        .is_none()
    {
        return Ok(Vec::new());
    }
    let comment = DescribedObject {
        objoid: namespace_oid(namespace),
        classoid: PG_NAMESPACE_OID,
        objsubid: 0,
    };
    descriptions().delete_statements(&comment.key())
}

/// Emits the comment `comment` on the extension whose oid is in register `oid`.
pub(crate) fn emit_extension_comment(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: usize,
    comment: &str,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, descriptions())?;
    let row = writer.alloc_row(program);
    program.emit_insn(Insn::NewRowid {
        cursor: writer.table_cursor(),
        rowid_reg: row.rowid,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Copy {
        src_reg: oid,
        dst_reg: row.column(OBJOID_COLUMN),
        extra_amount: 0,
    });
    program.emit_int(PG_EXTENSION_OID, row.column(CLASSOID_COLUMN));
    program.emit_int(0, row.column(OBJSUBID_COLUMN));
    program.emit_insn(Insn::String8 {
        value: comment.to_string(),
        dest: row.column(DESCRIPTION_COLUMN),
    });
    writer.insert(program, &row);
    Ok(())
}

/// What `pg_description` names an object by.
struct DescribedObject {
    objoid: i64,
    classoid: i64,
    objsubid: i64,
}

impl DescribedObject {
    /// The key of the comment of the object in `pg_description`.
    fn key(&self) -> [i64; 3] {
        [self.objoid, self.classoid, self.objsubid]
    }
}

/// Finds the object that a COMMENT ON statement names. Fails as PostgreSQL
/// does when the object does not exist, is of another kind than the
/// statement says, or belongs to a role whose privileges the current role
/// does not have.
fn described_object(conn: &Arc<Connection>, object: &PgCommentObject) -> Result<DescribedObject> {
    let schema = conn.current_schema();
    match object {
        PgCommentObject::Relation {
            kind,
            schema: schema_name,
            name,
        } => {
            let (_, class) = find_relation(conn, &schema, schema_name.as_deref(), name)?;
            if class.relkind != *kind {
                return Err(sqlstate_error(
                    ERRCODE_WRONG_OBJECT_TYPE,
                    format!("\"{name}\" is not {}", kind.with_article()),
                    None,
                ));
            }
            check_owner(conn, &schema, class, kind.name())?;
            Ok(DescribedObject {
                objoid: class.oid,
                classoid: PG_CLASS_OID,
                objsubid: 0,
            })
        }
        PgCommentObject::Column {
            schema: schema_name,
            table,
            column,
        } => {
            let (namespace, class) = find_relation(conn, &schema, schema_name.as_deref(), table)?;
            let stored_table = match class.relkind {
                RelationKind::Table => schema.get_btree_table(namespace, table),
                _ => None,
            };
            let Some(stored_table) = stored_table else {
                return Err(not_supported(format!(
                    "COMMENT ON COLUMN of {}",
                    class.relkind.with_article()
                )));
            };
            let Some((position, _)) = stored_table.get_column(column) else {
                return Err(sqlstate_error(
                    ERRCODE_UNDEFINED_COLUMN,
                    format!("column \"{column}\" of relation \"{table}\" does not exist"),
                    None,
                ));
            };
            check_owner(conn, &schema, class, "relation")?;
            Ok(DescribedObject {
                objoid: class.oid,
                classoid: PG_CLASS_OID,
                objsubid: class.columns.number(position).stored(),
            })
        }
        PgCommentObject::Schema(name) => {
            let Some(namespace) = conn
                .qualifier(name)
                .filter(|namespace| !namespace.is_database())
            else {
                if crate::catalog::namespace_exists(conn, name) {
                    return Err(not_supported(format!("COMMENT ON SCHEMA {name}")));
                }
                return Err(crate::session::undefined_schema(name));
            };
            if !conn.current_role_is_superuser() {
                return Err(sqlstate_error(
                    ERRCODE_INSUFFICIENT_PRIVILEGE,
                    format!("must be owner of schema {name}"),
                    None,
                ));
            }
            Ok(DescribedObject {
                objoid: namespace_oid(namespace.target.id),
                classoid: PG_NAMESPACE_OID,
                objsubid: 0,
            })
        }
        PgCommentObject::Extension(name) => Ok(DescribedObject {
            objoid: crate::extension_catalog::extension_to_comment(conn, &schema, name)?,
            classoid: PG_EXTENSION_OID,
            objsubid: 0,
        }),
        PgCommentObject::Function(target) => {
            crate::sql_functions::check_is_not_built_in(conn, &schema, target)?;
            let function = crate::sql_functions::find_named_function(conn, &schema, target, false)?
                .ok_or_else(|| crate::sql_functions::undefined_function(conn, &schema, target))?;
            crate::sql_functions::check_owner(
                conn,
                &schema,
                function.owner(),
                "function",
                function.name(),
            )?;
            Ok(DescribedObject {
                objoid: function.oid(),
                classoid: PG_PROC_OID,
                objsubid: 0,
            })
        }
        PgCommentObject::Unsupported(kind) => Err(not_supported(format!("COMMENT ON {kind}"))),
    }
}

/// Fails unless the current role has the privileges of the owner of the
/// table `name`, of `schema_name` or else of the search path, as PostgreSQL
/// finds and checks the table of ALTER TABLE, CREATE INDEX and CREATE
/// POLICY: the schema, then the table, then its owner. Passes for a relation
/// that is not a table and for a catalog: the statement says what it does
/// with those.
pub(crate) fn check_table_owner(
    conn: &Arc<Connection>,
    schema_name: Option<&str>,
    name: &str,
) -> Result<()> {
    let schema = conn.current_schema();
    match lookup_relation(conn, &schema, schema_name, name)? {
        Some((_, class)) if class.relkind == RelationKind::Table => {
            check_owner(conn, &schema, class, "table")
        }
        Some(_) => Ok(()),
        None if is_catalog_relation(schema_name, name)
            || is_constraint_index(&schema, &lookup_namespaces(conn, schema_name), name) =>
        {
            Ok(())
        }
        None => Err(undefined_relation(schema_name, name)),
    }
}

/// The relation `name` of the main database, in `schema_name` or else in
/// the first namespace of the search path that has it, with its namespace.
fn find_relation<'a>(
    conn: &Arc<Connection>,
    schema: &'a Schema,
    schema_name: Option<&str>,
    name: &str,
) -> Result<(NamespaceId, &'a RelationClass)> {
    lookup_relation(conn, schema, schema_name, name)?.ok_or_else(|| {
        if is_catalog_relation(schema_name, name) {
            return not_supported("COMMENT ON a system catalog relation");
        }
        if is_constraint_index(schema, &lookup_namespaces(conn, schema_name), name) {
            return not_supported("COMMENT ON the index of a constraint");
        }
        undefined_relation(schema_name, name)
    })
}

/// [`find_relation`], with None when pg_class lists no relation of that
/// name. Fails when `schema_name` names no schema, or a schema that the
/// current role has no USAGE on.
fn lookup_relation<'a>(
    conn: &Arc<Connection>,
    schema: &'a Schema,
    schema_name: Option<&str>,
    name: &str,
) -> Result<Option<(NamespaceId, &'a RelationClass)>> {
    match schema_name {
        Some(schema_name) => {
            if !crate::catalog::namespace_exists(conn, schema_name) {
                return Err(crate::session::undefined_schema(schema_name));
            }
            check_schema_usage(conn, schema_name)?;
        }
        // pg_class has no rows for the catalogs, so the callers tell them by name.
        None if crate::session::finds_catalog_relation(conn, name) => return Ok(None),
        None => {}
    }
    let classes = class_catalog(schema);
    Ok(lookup_namespaces(conn, schema_name)
        .into_iter()
        .find_map(|namespace| Some((namespace, classes?.get_by_name(namespace, name)?))))
}

/// The namespaces of the main database that a relation of `schema_name`, or
/// else of the search path, is looked up in, in order.
fn lookup_namespaces(conn: &Arc<Connection>, schema_name: Option<&str>) -> Vec<NamespaceId> {
    relation_lookup_namespaces(conn, schema_name)
        .into_iter()
        .filter(|namespace| namespace.database_id() == MAIN_DB_ID)
        .map(|namespace| namespace.target.id)
        .collect()
}

/// PostgreSQL's error for a relation name, written with or without a
/// schema, that names no relation.
pub(crate) fn undefined_relation(schema_name: Option<&str>, name: &str) -> LimboError {
    let name = match schema_name {
        Some(schema_name) => format!("{schema_name}.{name}"),
        None => name.to_string(),
    };
    sqlstate_error(
        ERRCODE_UNDEFINED_TABLE,
        format!("relation \"{name}\" does not exist"),
        None,
    )
}

fn is_catalog_relation(schema_name: Option<&str>, name: &str) -> bool {
    match schema_name {
        Some("information_schema") => true,
        Some("pg_catalog") | None => is_catalog_table_name(name),
        Some(_) => false,
    }
}

/// Whether `name` is the PostgreSQL name of the index of a PRIMARY KEY or
/// UNIQUE constraint of a table in one of `namespaces`.
fn is_constraint_index(schema: &Schema, namespaces: &[NamespaceId], name: &str) -> bool {
    let Some(classes) = class_catalog(schema) else {
        return false;
    };
    classes.classes().any(|class| {
        class.relkind == RelationKind::Index
            && namespaces.contains(&class.relnamespace)
            && class.relname == name
    })
}

/// Fails unless the current role has the privileges of the owner of
/// `class`, which the error names as `kind_name` and its name.
pub(crate) fn check_owner(
    conn: &Connection,
    schema: &Schema,
    class: &RelationClass,
    kind_name: &str,
) -> Result<()> {
    if conn.current_role_is_superuser()
        || schema_roles(schema).has_privileges_of(conn.current_role(), class.relowner)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of {kind_name} {}", class.relname),
        None,
    ))
}

/// What the running statement drops: a relation, a column of one, a
/// function, or an extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// The relation itself: its comment and the comments of its columns go.
    Relation,
    /// A function: its comment goes.
    Function,
    /// An extension: its comment goes.
    Extension,
    /// The column with this number: its comment goes.
    Column(AttrNumber),
}

/// Deletes the comments that go with what the running statement drops from
/// the relation, function or extension with oid `oid`.
pub(crate) fn emit_delete_comments(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
    dropped: Dropped,
) -> Result<()> {
    // A database that the frontend never opened writable has no stored
    // table, and so no comments.
    let Some(writer) = CatalogWriter::open(program, schema, descriptions())? else {
        return Ok(());
    };
    let objoid_reg = program.alloc_register();
    program.emit_int(oid, objoid_reg);
    let classoid_reg = program.alloc_register();
    let classoid = match dropped {
        Dropped::Relation | Dropped::Column(_) => PG_CLASS_OID,
        Dropped::Function => PG_PROC_OID,
        Dropped::Extension => PG_EXTENSION_OID,
    };
    program.emit_int(classoid, classoid_reg);

    writer.for_each_row(program, |program, row, next| {
        for (column, expected_reg) in [(OBJOID_COLUMN, objoid_reg), (CLASSOID_COLUMN, classoid_reg)]
        {
            program.emit_insn(Insn::Ne {
                lhs: row.column(column),
                rhs: expected_reg,
                target_pc: next,
                flags: CmpInsFlags::default().jump_if_null(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        if let Dropped::Column(number) = dropped {
            let number_reg = program.alloc_register();
            program.emit_int(number.stored(), number_reg);
            program.emit_insn(Insn::Ne {
                lhs: row.column(OBJSUBID_COLUMN),
                rhs: number_reg,
                target_pc: next,
                flags: CmpInsFlags::default().jump_if_null(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        writer.delete(program, row);
    });
    Ok(())
}
