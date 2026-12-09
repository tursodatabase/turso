//! The rows of `pg_constraint`: one for each PRIMARY KEY, UNIQUE, FOREIGN
//! KEY and CHECK constraint of a table of the main database.
//!
//! `pg_constraint` is a catalog of [`crate::catalog_table`]. A statement that
//! creates a constraint inserts its row in the stored table with the next oid
//! of the database, and the constraint keeps that oid. A statement that drops
//! a constraint, or the table of a constraint, deletes the row. The load of
//! the schema state reads the oid, the table, the name, the type, the index
//! and the referenced table of each row into a [`ConstraintCatalog`].
//!
//! The engine keeps the constraints of a table in the schema of the table,
//! without an oid. [`source_of`] finds the constraint of a row again, by the
//! table of the row and:
//! - its name, for a FOREIGN KEY or a CHECK constraint. The PostgreSQL
//!   translator gives each of them a name, which the stored text of the table
//!   keeps;
//! - its index (`conindid`), for a PRIMARY KEY or a UNIQUE constraint. The
//!   index of the primary key of a rowid table is the table itself: its class
//!   row has no object in the schema.
//!
//! `conkey` and `confkey` have the numbers of columns. The number of a column
//! is its position in the table, so a statement that drops a column writes
//! the new numbers of the constraints of the table and of the foreign keys
//! that reference it.
//!
//! `conbin` is of the type `pg_node_tree` in PostgreSQL: a form that only the
//! server reads, and that `pg_get_expr` prints. The engine keeps the
//! condition of a CHECK constraint in the SQL of its table, and changes that
//! SQL when a column gets a new name. So the stored form here only names the
//! constraint: `{"conbin":<oid>}`. `pg_get_expr` reads the form with
//! [`check_expression`] and prints the condition that the constraint has now.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use turso_core::ast::{self, RefAct};
use turso_core::schema::{BTreeTable, CheckConstraint, ForeignKey, Schema, UniqueSet};
use turso_core::{
    walk_expr, CatalogApply, CmdContext, CmdOrigin, Connection, DropColumn, Insn, LimboError,
    NamespaceId, Numeric, ProgramBuilder, Result, Value, WalkControl, MAIN_DB_ID,
};
use turso_pg_catalog::{CatalogTable, PgConstraint};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::sqlstate::SQLSTATE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates, RowRegs};
use crate::classes::{class_catalog, ClassCatalog};
use crate::error::{not_supported, sqlstate_error};
use crate::namespaces::namespace_oid;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const CONNAME_COLUMN: usize = 1;
const CONNAMESPACE_COLUMN: usize = 2;
const CONTYPE_COLUMN: usize = 3;
const CONDEFERRABLE_COLUMN: usize = 4;
const CONDEFERRED_COLUMN: usize = 5;
const CONENFORCED_COLUMN: usize = 6;
const CONVALIDATED_COLUMN: usize = 7;
const CONRELID_COLUMN: usize = 8;
const CONTYPID_COLUMN: usize = 9;
const CONINDID_COLUMN: usize = 10;
const CONPARENTID_COLUMN: usize = 11;
const CONFRELID_COLUMN: usize = 12;
const CONFUPDTYPE_COLUMN: usize = 13;
const CONFDELTYPE_COLUMN: usize = 14;
const CONFMATCHTYPE_COLUMN: usize = 15;
const CONISLOCAL_COLUMN: usize = 16;
const CONINHCOUNT_COLUMN: usize = 17;
const CONNOINHERIT_COLUMN: usize = 18;
const CONPERIOD_COLUMN: usize = 19;
const CONKEY_COLUMN: usize = 20;
const CONFKEY_COLUMN: usize = 21;
const CONBIN_COLUMN: usize = 27;

/// The type of a constraint, as `contype` holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr)]
pub(crate) enum ConstraintKind {
    #[strum(serialize = "p")]
    PrimaryKey,
    #[strum(serialize = "u")]
    Unique,
    #[strum(serialize = "f")]
    ForeignKey,
    #[strum(serialize = "c")]
    Check,
}

/// What the schema state keeps of a stored row of `pg_constraint`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredConstraint {
    pub(crate) oid: i64,
    /// `conrelid`: the oid of the table of the constraint.
    pub(crate) table_oid: i64,
    /// `conname`.
    pub(crate) name: String,
    /// `contype`.
    pub(crate) kind: ConstraintKind,
    /// `conindid`: the index of a PRIMARY KEY or UNIQUE constraint, or the
    /// index of the referenced key of a foreign key. 0 for a CHECK.
    pub(crate) index_oid: i64,
    /// `confrelid`: the table that a foreign key references, 0 for any other
    /// constraint.
    pub(crate) referenced_table_oid: i64,
}

/// The stored rows of `pg_constraint`, as the schema state keeps them.
#[derive(Debug, Clone, Default)]
pub(crate) struct ConstraintCatalog {
    by_oid: BTreeMap<i64, StoredConstraint>,
}

impl ConstraintCatalog {
    /// The catalog of `rows`, the rows that [`schema_state_query`] read.
    /// Stored rows are input from disk, so an invalid row is corruption.
    pub(crate) fn from_rows(rows: &[Vec<Value>]) -> Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            let constraint = stored_constraint(row).ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "{} has an invalid row: {row:?}",
                    PgConstraint::NAME
                ))
            })?;
            catalog.by_oid.insert(constraint.oid, constraint);
        }
        Ok(catalog)
    }

    /// The constraint with the oid `oid`.
    pub(crate) fn get(&self, oid: i64) -> Option<&StoredConstraint> {
        self.by_oid.get(&oid)
    }

    /// The constraints, in the order of their oids.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &StoredConstraint> {
        self.by_oid.values()
    }

    /// The constraints of the table with the oid `table_oid`, in the order of
    /// their oids.
    pub(crate) fn of_table(&self, table_oid: i64) -> impl Iterator<Item = &StoredConstraint> {
        self.iter()
            .filter(move |constraint| constraint.table_oid == table_oid)
    }

    /// The foreign keys of the other tables that reference the table with the
    /// oid `table_oid`.
    fn referencing(&self, table_oid: i64) -> impl Iterator<Item = &StoredConstraint> {
        self.iter().filter(move |constraint| {
            constraint.kind == ConstraintKind::ForeignKey
                && constraint.referenced_table_oid == table_oid
                && constraint.table_oid != table_oid
        })
    }
}

/// The constraint of `row`, a row that [`schema_state_query`] read. None when
/// the row is not valid.
fn stored_constraint(row: &[Value]) -> Option<StoredConstraint> {
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(value)) if *value >= 0 => Some(*value),
        _ => None,
    };
    let [oid, table_oid, name, kind, index_oid, referenced_table_oid] = row else {
        return None;
    };
    let (Value::Text(name), Value::Text(kind)) = (name, kind) else {
        return None;
    };
    Some(StoredConstraint {
        oid: integer(oid).filter(|oid| *oid > 0)?,
        table_oid: integer(table_oid).filter(|oid| *oid > 0)?,
        name: name.as_str().to_string(),
        kind: kind.as_str().parse().ok()?,
        index_oid: integer(index_oid)?,
        referenced_table_oid: integer(referenced_table_oid)?,
    })
}

/// The query that reads what the schema state keeps of each row of the
/// stored table of `pg_constraint`, or None when the database has no such
/// table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgConstraint::NAME)
        .then(|| {
            format!(
                "SELECT oid, conrelid, conname, contype, conindid, confrelid FROM {}",
                PgConstraint::NAME
            )
        })
}

/// The stored constraints of the schema state of `schema`, None when the
/// state is not loaded.
pub(crate) fn constraint_catalog(schema: &Schema) -> Option<&ConstraintCatalog> {
    schema_state(schema).map(|state| state.constraints.as_ref())
}

/// Returns two values from the rows of pg_constraint:
/// - whether a constraint of the namespace `namespace` has the name `name`
/// - whether one of those constraints belongs to the table `table` of that
///   namespace
pub(crate) fn pg_constraint_name_use(
    schema: &Schema,
    namespace: NamespaceId,
    table: &str,
    name: &str,
) -> (bool, bool) {
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return (false, false);
    };
    let table_oid = classes.get_by_name(namespace, table).map(|class| class.oid);
    let mut in_namespace = false;
    let mut of_table = false;
    for constraint in constraints
        .iter()
        .filter(|constraint| constraint.name == name)
    {
        let table_namespace = classes
            .get_by_oid(constraint.table_oid)
            .map(|class| class.relnamespace);
        if table_namespace == Some(namespace) {
            in_namespace = true;
            of_table |= table_oid == Some(constraint.table_oid);
        }
    }
    (in_namespace, of_table)
}

// ──────────────────────────────────────────────────────────────────────
// pg_get_constraintdef and pg_get_expr
// ──────────────────────────────────────────────────────────────────────

/// The definition of the constraint with the oid `oid`, as
/// `pg_get_constraintdef` prints it.
pub(crate) fn pg_get_constraintdef(conn: &Connection, oid: i64) -> Option<String> {
    let schema = conn.current_schema();
    let classes = class_catalog(&schema)?;
    let stored = constraint_catalog(&schema)?.get(oid)?;
    let (namespace, table) = table_of(&schema, classes, stored.table_oid)?;
    let source = source_of(&schema, stored, namespace, &table)?;
    let column_list = |table: Option<&BTreeTable>, names: Vec<&str>| {
        names
            .into_iter()
            .map(|name| {
                let declared_name = table
                    .and_then(|table| table.get_column(name))
                    .and_then(|(_, column)| column.name.as_deref())
                    .unwrap_or(name);
                quote_identifier(declared_name)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let def = match source {
        ConstraintSource::RowidPrimaryKey => format!(
            "PRIMARY KEY ({})",
            column_list(
                Some(&table),
                table
                    .primary_key_columns
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect()
            )
        ),
        ConstraintSource::Unique(set) => {
            let keyword = match source.kind(&table) {
                ConstraintKind::PrimaryKey => "PRIMARY KEY",
                _ => "UNIQUE",
            };
            let columns = column_list(
                Some(&table),
                set.columns
                    .iter()
                    .map(|column| column.name.as_str())
                    .collect(),
            );
            format!("{keyword} ({columns})")
        }
        ConstraintSource::ForeignKey(fk) => {
            let parent = schema.get_btree_table(fk.parent_namespace, fk.parent_table.as_str());
            let child_columns = column_list(
                Some(&table),
                fk.child_columns.iter().map(String::as_str).collect(),
            );
            let parent_columns =
                column_list(parent.as_deref(), referenced_columns(fk, parent.as_deref()));
            let parent_name = crate::catalog::relation_name(
                conn,
                &schema,
                fk.parent_namespace,
                &fk.parent_table.key(),
            );
            let mut def =
                format!("FOREIGN KEY ({child_columns}) REFERENCES {parent_name}({parent_columns})");
            for (clause, act) in [("ON UPDATE", &fk.on_update), ("ON DELETE", &fk.on_delete)] {
                if let Some(action) = ref_act_to_sql(act) {
                    def.push_str(&format!(" {clause} {action}"));
                }
            }
            def
        }
        ConstraintSource::Check(check) => format!(
            "CHECK ({})",
            crate::catalog::check_condition_text(conn, &check.expr, &table)
        ),
    };
    Some(def)
}

/// The SQL of a referential action, None for NO ACTION, which a definition
/// leaves out.
fn ref_act_to_sql(act: &RefAct) -> Option<&'static str> {
    match act {
        RefAct::NoAction => None,
        RefAct::Restrict => Some("RESTRICT"),
        RefAct::Cascade => Some("CASCADE"),
        RefAct::SetNull => Some("SET NULL"),
        RefAct::SetDefault => Some("SET DEFAULT"),
    }
}

/// The stored form of `conbin`: the oid of the constraint that has the
/// condition.
#[derive(Serialize, Deserialize)]
struct StoredExpression {
    conbin: i64,
}

/// The oid of the constraint whose condition `stored`, a value of `conbin`,
/// stands for. None when `stored` is not the stored form of `conbin`.
pub(crate) fn check_expression(stored: &str) -> Option<i64> {
    let stored: StoredExpression = serde_json::from_str(stored).ok()?;
    Some(stored.conbin)
}

/// PostgreSQL's text of the condition of the CHECK constraint with the oid
/// `oid`. None when there is no such constraint.
pub(crate) fn check_expression_text(conn: &Connection, oid: i64) -> Option<String> {
    let schema = conn.current_schema();
    let classes = class_catalog(&schema)?;
    let stored = constraint_catalog(&schema)?.get(oid)?;
    let (namespace, table) = table_of(&schema, classes, stored.table_oid)?;
    match source_of(&schema, stored, namespace, &table)? {
        ConstraintSource::Check(check) => Some(crate::catalog::check_condition_text(
            conn,
            &check.expr,
            &table,
        )),
        _ => None,
    }
}

// ──────────────────────────────────────────────────────────────────────
// The statements of the engine that change constraints
// ──────────────────────────────────────────────────────────────────────

/// Inserts the rows of the CHECK constraints of `table`, a new table of
/// `namespace` whose class row has the oid in `table_oid_reg`.
///
/// PostgreSQL creates the CHECK constraints of a new table before its
/// indexes, in the order of the statement.
pub(crate) fn emit_new_table_checks(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    table: &BTreeTable,
    table_oid_reg: usize,
) -> Result<()> {
    // FIXME(pg-create-table-order): PostgreSQL gives the oids in the order
    // of the statement. The schema keeps the CHECK constraints of the table
    // before those of the columns, and not where the statement wrote them,
    // so the constraints of the columns come first here, which is the
    // order of the statement when the table constraints follow the
    // columns. Constraints with their place in the statement would replace
    // this order.
    let checks = table_checks(ctx.schema, table);
    let checks = checks
        .iter()
        .filter(|check| check.column.is_some())
        .chain(checks.iter().filter(|check| check.column.is_none()));
    for check in checks {
        let new = NewConstraint::of_source(
            ConstraintSource::Check(check),
            check.name.as_deref(),
            namespace,
            table,
            OidSource::Register(table_oid_reg),
            None,
            OidSource::Value(0),
        )?;
        emit_new_constraint(program, ctx, &new)?;
    }
    Ok(())
}

/// Inserts the row of the PRIMARY KEY or UNIQUE constraint `source` of
/// `table` of `namespace`. PostgreSQL gives the constraint the name of its
/// index, which is `name` and has the oid in `index_oid_reg`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_new_key(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    table: &BTreeTable,
    table_oid: OidSource,
    source: ConstraintSource<'_>,
    name: &str,
    index_oid_reg: usize,
) -> Result<()> {
    let new = NewConstraint::of_source(
        source,
        Some(name),
        namespace,
        table,
        table_oid,
        None,
        OidSource::Register(index_oid_reg),
    )?;
    emit_new_constraint(program, ctx, &new)
}

/// Inserts the rows of the foreign keys of `table`, a new table that the
/// schema calls `name` in `namespace`, whose class row has the oid in
/// `table_oid_reg`. PostgreSQL
/// creates them after the indexes of the table. `new_indexes` are the
/// indexes of the table, which a foreign key of the table to itself can
/// reference.
pub(crate) fn emit_new_table_foreign_keys(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table: &BTreeTable,
    table_oid_reg: usize,
    new_indexes: &[ReferencedIndex],
) -> Result<()> {
    // FIXME(pg-create-table-order): As in emit_new_table_checks, the
    // foreign keys of the columns come first.
    let mut foreign_keys: Vec<&ForeignKey> = table.foreign_keys.iter().map(|fk| &**fk).collect();
    foreign_keys.sort_by_key(|fk| fk.placement);
    for fk in foreign_keys {
        emit_new_foreign_key(
            program,
            ctx,
            namespace,
            name,
            table,
            OidSource::Register(table_oid_reg),
            fk,
            new_indexes,
        )?;
    }
    Ok(())
}

/// Inserts the row of the constraint `name` that ALTER TABLE ... ADD
/// CONSTRAINT adds to the table `table_name` of `namespace` with the class
/// row `table_oid`, 0 when the table has none. `table` is the table with
/// the constraint. `index_oid_reg` has the oid of the index of a new UNIQUE
/// constraint.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_added_constraint(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    table_name: &str,
    table: &BTreeTable,
    table_oid: i64,
    name: &str,
    index_oid_reg: Option<usize>,
) -> Result<()> {
    if !writes_rows_of(ctx, (table_oid != 0).then_some(table_oid)) {
        return Ok(());
    }
    let table_oid = OidSource::Value(table_oid);
    if let Some(index_oid_reg) = index_oid_reg {
        // The table has the set of the new constraint after the sets that
        // it had.
        let set = table
            .unique_sets
            .last()
            .expect("a table with a new UNIQUE constraint has its set");
        return emit_new_key(
            program,
            ctx,
            namespace,
            table,
            table_oid,
            ConstraintSource::Unique(set),
            name,
            index_oid_reg,
        );
    }
    if let Some(fk) = table
        .foreign_keys
        .iter()
        .find(|fk| fk.constraint_name.as_deref() == Some(name))
    {
        return emit_new_foreign_key(
            program,
            ctx,
            namespace,
            table_name,
            table,
            table_oid,
            fk,
            &[],
        );
    }
    let check = table_checks(ctx.schema, table)
        .into_iter()
        .find(|check| check.name.as_deref() == Some(name))
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "the table \"{}\" has no new constraint \"{name}\"",
                table.name.as_str()
            ))
        })?;
    let new = NewConstraint::of_source(
        ConstraintSource::Check(check),
        Some(name),
        namespace,
        table,
        table_oid,
        None,
        OidSource::Value(0),
    )?;
    emit_new_constraint(program, ctx, &new)
}

/// Inserts the row of the new foreign key `fk` of `table`, which the schema
/// calls `name` in `namespace`. `new_indexes` are the indexes that the
/// statement creates on `table`, after those that it has.
#[expect(clippy::too_many_arguments)]
fn emit_new_foreign_key(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table: &BTreeTable,
    table_oid: OidSource,
    fk: &ForeignKey,
    new_indexes: &[ReferencedIndex],
) -> Result<()> {
    let schema = ctx.schema;
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return Ok(());
    };
    let to_itself = fk.parent_namespace == namespace && fk.parent_table.is(name);
    let other_parent;
    let (parent, parent_oid, mut indexes) = if to_itself {
        let indexes = match table_oid {
            OidSource::Value(oid) => {
                referenced_indexes(schema, classes, constraints, namespace, table, oid)
            }
            OidSource::Register(_) => Vec::new(),
        };
        (table, table_oid, indexes)
    } else {
        let not_found = || {
            not_supported(format!(
                "the foreign key \"{}\" to a table without a class row",
                fk.constraint_name.as_deref().unwrap_or_default()
            ))
        };
        let parent_class = classes
            .get_by_name(fk.parent_namespace, &fk.parent_table.key())
            .ok_or_else(not_found)?;
        other_parent = schema
            .get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
            .ok_or_else(not_found)?;
        let indexes = referenced_indexes(
            schema,
            classes,
            constraints,
            fk.parent_namespace,
            &other_parent,
            parent_class.oid,
        );
        (&*other_parent, OidSource::Value(parent_class.oid), indexes)
    };
    if to_itself {
        indexes.extend(new_indexes.iter().cloned());
    }
    let index_oid = foreign_key_index(&indexes, fk, parent).ok_or_else(|| {
        not_supported(format!(
            "the foreign key \"{}\" without a unique index of its referenced columns",
            fk.constraint_name.as_deref().unwrap_or_default()
        ))
    })?;
    let new = NewConstraint::of_source(
        ConstraintSource::ForeignKey(fk),
        fk.constraint_name.as_deref(),
        namespace,
        table,
        table_oid,
        Some((parent, parent_oid)),
        index_oid,
    )?;
    emit_new_constraint(program, ctx, &new)
}

/// Refuses as PostgreSQL does a DROP TABLE of the table `name` of
/// `namespace` when a foreign key of another table references it, and
/// deletes the rows of the constraints of the table.
///
/// PostgreSQL drops such a foreign key with CASCADE. The frontend runs each
/// table of a DROP of several tables, and of DROP SCHEMA, as its own
/// statement. A foreign key of a table that the same DROP drops does not
/// stop it.
pub(crate) fn emit_drop_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
) -> Result<()> {
    let schema = ctx.schema;
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return Ok(());
    };
    let Some(class) = classes.get_by_name(namespace, name) else {
        return Ok(());
    };
    if !writes_rows_of(ctx, Some(class.oid)) {
        return Ok(());
    }
    let table_name = crate::catalog::class_name(ctx.connection, schema, class);
    let session = crate::session::session_state(ctx.connection).ok();
    // The statement drops the table of such a foreign key too.
    let is_dropped =
        |table_oid: i64| session.is_some_and(|session| session.is_table_being_dropped(table_oid));
    let dependents: Vec<String> = constraints
        .referencing(class.oid)
        .filter(|fk| !is_dropped(fk.table_oid))
        .map(|fk| {
            let child = classes
                .get_by_oid(fk.table_oid)
                .map_or_else(String::new, |child| {
                    crate::catalog::class_name(ctx.connection, schema, child)
                });
            format!(
                "constraint {} on table {child} depends on table {table_name}",
                fk.name
            )
        })
        .collect();
    if !dependents.is_empty() {
        return Err(LimboError::dependent_objects(
            format!("table {table_name}"),
            dependents,
        ));
    }
    for constraint in constraints.of_table(class.oid) {
        emit_drop_constraint(program, schema, constraint.oid)?;
    }
    Ok(())
}

/// Refuses as PostgreSQL does a DROP INDEX of the index `name` of
/// `namespace` when a foreign key depends on it.
pub(crate) fn refuse_drop_index(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
) -> Result<()> {
    let schema = ctx.schema;
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return Ok(());
    };
    let Some(index) = classes.get_by_name(namespace, name) else {
        return Ok(());
    };
    let index_name = crate::catalog::class_name(ctx.connection, schema, index);
    let dependents: Vec<String> = constraints
        .iter()
        .filter(|constraint| {
            constraint.kind == ConstraintKind::ForeignKey && constraint.index_oid == index.oid
        })
        .map(|fk| {
            let child = classes
                .get_by_oid(fk.table_oid)
                .map_or_else(String::new, |child| {
                    crate::catalog::class_name(ctx.connection, schema, child)
                });
            format!(
                "constraint {} on table {child} depends on index {index_name}",
                fk.name
            )
        })
        .collect();
    if dependents.is_empty() {
        return Ok(());
    }
    Err(LimboError::dependent_objects(
        format!("index {index_name}"),
        dependents,
    ))
}

/// Writes the rows of the constraints of the table that loses a column:
/// deletes the row of each constraint that the statement drops with the
/// column, and writes the new `conkey` and `confkey` of the constraints of
/// the table and of the foreign keys that reference it. The number of a
/// column is its position in the table, so the columns after the dropped one
/// get new numbers.
pub(crate) fn emit_after_dropped_column(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &DropColumn<'_>,
) -> Result<()> {
    let schema = ctx.schema;
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return Ok(());
    };
    let (Some(table_class), Some(old_table)) = (
        classes.get_by_name(column.namespace, column.name),
        schema.get_btree_table(column.namespace, column.name),
    ) else {
        return Ok(());
    };
    if !writes_rows_of(ctx, Some(table_class.oid)) {
        return Ok(());
    }
    let new_table = column.table;
    let unmatched = |stored: &StoredConstraint| {
        LimboError::Corrupt(format!(
            "the {} row of the constraint \"{}\" has no constraint in its table",
            PgConstraint::NAME,
            stored.name
        ))
    };
    // The table that a foreign key references, before and after the change.
    let parents = |fk: &ForeignKey| -> (Option<Arc<BTreeTable>>, Option<&BTreeTable>) {
        let parent = schema.get_btree_table(fk.parent_namespace, fk.parent_table.as_str());
        let is_self = parent
            .as_ref()
            .is_some_and(|parent| Arc::ptr_eq(parent, &old_table));
        (parent, is_self.then_some(new_table))
    };
    for stored in constraints.of_table(table_class.oid) {
        let old = source_of(schema, stored, column.namespace, &old_table)
            .ok_or_else(|| unmatched(stored))?;
        let Some(new) = same_source(old, new_table) else {
            emit_drop_constraint(program, schema, stored.oid)?;
            continue;
        };
        let (old_parent, new_parent) = match old {
            ConstraintSource::ForeignKey(fk) => parents(fk),
            _ => (None, None),
        };
        let new_parent = new_parent.or(old_parent.as_deref());
        let before = column_numbers(old, &old_table, old_parent.as_deref());
        let after = column_numbers(new, new_table, new_parent);
        if before != after {
            emit_set_column_numbers(
                program,
                schema,
                stored.oid,
                after.0.as_deref(),
                after.1.as_deref(),
            )?;
        }
    }
    for stored in constraints.referencing(table_class.oid) {
        let (namespace, child) =
            table_of(schema, classes, stored.table_oid).ok_or_else(|| unmatched(stored))?;
        let source =
            source_of(schema, stored, namespace, &child).ok_or_else(|| unmatched(stored))?;
        let before = column_numbers(source, &child, Some(&old_table));
        let after = column_numbers(source, &child, Some(new_table));
        if before != after {
            emit_set_column_numbers(
                program,
                schema,
                stored.oid,
                after.0.as_deref(),
                after.1.as_deref(),
            )?;
        }
    }
    Ok(())
}

/// Refuses a statement that gives the table `table` of the class row
/// `table_oid` a constraint that has no row: ALTER TABLE ... ADD COLUMN with
/// a constraint, which the translator refuses before.
pub(crate) fn refuse_new_constraints(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table: &BTreeTable,
) -> Result<()> {
    let Some(old_table) = ctx.schema.get_btree_table(namespace, name) else {
        return Ok(());
    };
    let count = |table: &BTreeTable| {
        usize::from(table.get_rowid_alias_column().is_some())
            + table.unique_sets.len()
            + table.foreign_keys.len()
            + table_checks(ctx.schema, table).len()
    };
    if count(table) != count(&old_table) {
        return Err(not_supported(
            "ALTER TABLE ... ADD COLUMN with a constraint",
        ));
    }
    Ok(())
}

/// A constraint row that the statement inserted.
#[derive(Debug)]
struct ConstraintCreated {
    name: String,
    kind: ConstraintKind,
}

impl CatalogApply for ConstraintCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let [oid, table_oid, index_oid, referenced_table_oid] = values else {
            return Err(LimboError::InternalError(
                "a created constraint carries its oid, its table, its index and its referenced table"
                    .to_string(),
            ));
        };
        let integer = |value: &Value| match value {
            Value::Numeric(Numeric::Integer(value)) => Ok(*value),
            other => Err(LimboError::InternalError(format!(
                "the constraint change read back {other:?} where an integer was written"
            ))),
        };
        let constraint = StoredConstraint {
            oid: integer(oid)?,
            table_oid: integer(table_oid)?,
            name: self.name.clone(),
            kind: self.kind,
            index_oid: integer(index_oid)?,
            referenced_table_oid: integer(referenced_table_oid)?,
        };
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.constraints)
                .by_oid
                .insert(constraint.oid, constraint);
            Ok(())
        })
    }
}

/// A constraint row that the statement deleted.
#[derive(Debug)]
struct ConstraintDropped {
    oid: i64,
}

impl CatalogApply for ConstraintDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.constraints)
                .by_oid
                .remove(&self.oid);
            Ok(())
        })
    }
}

// ──────────────────────────────────────────────────────────────────────
// The statements that write the rows
// ──────────────────────────────────────────────────────────────────────

/// Where a statement takes an oid from.
#[derive(Debug, Clone, Copy)]
pub(crate) enum OidSource {
    Value(i64),
    /// The register of an object that the same statement creates.
    Register(usize),
}

/// What a statement that creates a constraint writes in its row.
pub(crate) struct NewConstraint<'a> {
    pub(crate) name: &'a str,
    pub(crate) kind: ConstraintKind,
    pub(crate) namespace: NamespaceId,
    pub(crate) table_oid: OidSource,
    /// `conindid`, 0 for a CHECK.
    pub(crate) index_oid: OidSource,
    /// `confrelid`, 0 for a constraint that is not a foreign key.
    pub(crate) referenced_table_oid: OidSource,
    /// The foreign key, for its actions.
    pub(crate) foreign_key: Option<&'a ForeignKey>,
    pub(crate) conkey: Option<Vec<i64>>,
    pub(crate) confkey: Option<Vec<i64>>,
}

impl<'a> NewConstraint<'a> {
    /// The row of the constraint `source` of `table`, the table of the oid
    /// `table_oid` of `namespace`. `parent` is the table that a foreign key
    /// references, with its oid. `index_oid` is the index of the constraint
    /// as [`StoredConstraint::index_oid`] says. Fails with 0A000 for a
    /// constraint without a name, which the PostgreSQL translator never
    /// makes.
    pub(crate) fn of_source(
        source: ConstraintSource<'a>,
        name: Option<&'a str>,
        namespace: NamespaceId,
        table: &BTreeTable,
        table_oid: OidSource,
        parent: Option<(&BTreeTable, OidSource)>,
        index_oid: OidSource,
    ) -> Result<Self> {
        let name = name.ok_or_else(|| not_supported("a constraint without a name"))?;
        let (conkey, confkey) = column_numbers(source, table, parent.map(|(parent, _)| parent));
        // A foreign key always has its parent: of_source has no row to write
        // without the oid of the parent.
        let (foreign_key, referenced_table_oid) = match source {
            ConstraintSource::ForeignKey(fk) => {
                let (_, parent_oid) = parent.ok_or_else(|| {
                    not_supported("a foreign key that references a table without a class row")
                })?;
                (Some(fk), parent_oid)
            }
            _ => (None, OidSource::Value(0)),
        };
        Ok(Self {
            name,
            kind: source.kind(table),
            namespace,
            table_oid,
            index_oid,
            referenced_table_oid,
            foreign_key,
            conkey,
            confkey,
        })
    }
}

/// The text of an `int2[]` of `numbers`, as PostgreSQL prints it.
fn array_text(numbers: &[i64]) -> String {
    let numbers: Vec<String> = numbers.iter().map(i64::to_string).collect();
    format!("{{{}}}", numbers.join(","))
}

/// Emits the insert of the row of the new constraint `new`, with the next
/// oid of the database.
pub(crate) fn emit_new_constraint(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    new: &NewConstraint<'_>,
) -> Result<()> {
    if new
        .conkey
        .iter()
        .chain(&new.confkey)
        .flatten()
        .any(|number| *number == 0)
    {
        return Err(not_supported(format!(
            "the constraint \"{}\" on a column that its table does not have",
            new.name
        )));
    }
    let writer = open_writer(program, ctx.schema)?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    let text = |program: &mut ProgramBuilder, column: usize, value: String| {
        program.emit_insn(Insn::String8 {
            value,
            dest: row.column(column),
        });
    };
    let oid = |program: &mut ProgramBuilder, column: usize, source: OidSource| match source {
        OidSource::Value(value) => program.emit_int(value, row.column(column)),
        OidSource::Register(src_reg) => program.emit_insn(Insn::Copy {
            src_reg,
            dst_reg: row.column(column),
            extra_amount: 0,
        }),
    };
    text(program, CONNAME_COLUMN, new.name.to_string());
    let kind: &'static str = new.kind.into();
    text(program, CONTYPE_COLUMN, kind.to_string());
    oid(program, CONRELID_COLUMN, new.table_oid);
    oid(program, CONINDID_COLUMN, new.index_oid);
    oid(program, CONFRELID_COLUMN, new.referenced_table_oid);
    let deferred = i64::from(new.foreign_key.is_some_and(|fk| fk.deferred));
    let integers = [
        (CONNAMESPACE_COLUMN, namespace_oid(new.namespace)),
        (CONDEFERRABLE_COLUMN, deferred),
        (CONDEFERRED_COLUMN, deferred),
        (CONENFORCED_COLUMN, 1),
        (CONVALIDATED_COLUMN, 1),
        (CONTYPID_COLUMN, 0),
        (CONPARENTID_COLUMN, 0),
        (CONISLOCAL_COLUMN, 1),
        (CONINHCOUNT_COLUMN, 0),
        // PostgreSQL marks each constraint but a CHECK as not inherited.
        (
            CONNOINHERIT_COLUMN,
            i64::from(new.kind != ConstraintKind::Check),
        ),
        (CONPERIOD_COLUMN, 0),
    ];
    for (column, value) in integers {
        program.emit_int(value, row.column(column));
    }
    // A constraint that is not a foreign key has a space in each of the
    // three, as in PostgreSQL.
    let (update, delete, matching) = match new.foreign_key {
        // FIXME(pg-catalog): conpfeqop, conppeqop and conffeqop hold the
        // oids of the equality operators of the key columns in PostgreSQL,
        // from pg_operator for the types of the columns. The frontend does
        // not give the columns of a table the types of pg_type yet, so the
        // three are NULL.
        Some(fk) => (
            ref_act_to_char(&fk.on_update),
            ref_act_to_char(&fk.on_delete),
            // MATCH SIMPLE
            "s",
        ),
        None => (" ", " ", " "),
    };
    text(program, CONFUPDTYPE_COLUMN, update.to_string());
    text(program, CONFDELTYPE_COLUMN, delete.to_string());
    text(program, CONFMATCHTYPE_COLUMN, matching.to_string());
    if let Some(conkey) = &new.conkey {
        text(program, CONKEY_COLUMN, array_text(conkey));
    }
    if let Some(confkey) = &new.confkey {
        text(program, CONFKEY_COLUMN, array_text(confkey));
    }
    if new.kind == ConstraintKind::Check {
        // The text is the JSON of a `StoredExpression` with the oid of the
        // constraint, which the statement only has in a register.
        let dest = row.column(CONBIN_COLUMN);
        program.emit_insn(Insn::String8 {
            value: "{\"conbin\":".to_string(),
            dest,
        });
        program.emit_insn(Insn::Concat {
            lhs: dest,
            rhs: row.rowid,
            dest,
        });
        let end_reg = program.emit_string8_new_reg("}".to_string());
        program.emit_insn(Insn::Concat {
            lhs: dest,
            rhs: end_reg,
            dest,
        });
    }
    writer.insert(program, &row);
    emit_catalog_apply(
        program,
        ConstraintCreated {
            name: new.name.to_string(),
            kind: new.kind,
        },
        vec![
            row.rowid,
            row.column(CONRELID_COLUMN),
            row.column(CONINDID_COLUMN),
            row.column(CONFRELID_COLUMN),
        ],
    );
    Ok(())
}

/// Emits the deletion of the row of the constraint with the oid `oid`.
fn emit_drop_constraint(program: &mut ProgramBuilder, schema: &Schema, oid: i64) -> Result<()> {
    let (writer, row) = seek_constraint(program, schema, oid)?;
    writer.delete(program, &row);
    emit_catalog_apply(program, ConstraintDropped { oid }, vec![]);
    Ok(())
}

/// Emits the change of `conkey` and `confkey` of the constraint with the oid
/// `oid`.
fn emit_set_column_numbers(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
    conkey: Option<&[i64]>,
    confkey: Option<&[i64]>,
) -> Result<()> {
    let (writer, row) = seek_constraint(program, schema, oid)?;
    writer.update(
        program,
        &row,
        &[CONKEY_COLUMN, CONFKEY_COLUMN],
        Duplicates::Refuse,
        |program| {
            for (column, numbers) in [(CONKEY_COLUMN, conkey), (CONFKEY_COLUMN, confkey)] {
                let dest = row.column(column);
                match numbers {
                    Some(numbers) => program.emit_insn(Insn::String8 {
                        value: array_text(numbers),
                        dest,
                    }),
                    None => program.emit_insn(Insn::Null {
                        dest,
                        dest_end: None,
                    }),
                }
            }
        },
    );
    Ok(())
}

/// Opens the stored table of `pg_constraint` and moves to the row of the
/// constraint with the oid `oid`.
fn seek_constraint(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
) -> Result<(CatalogWriter, RowRegs)> {
    let writer = open_writer(program, schema)?;
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for the constraint {oid}", PgConstraint::NAME),
    );
    Ok((writer, row))
}

/// Opens the stored table of `pg_constraint` for writing.
fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgConstraint>())?.ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", PgConstraint::NAME),
            None,
        )
    })
}

/// Whether the statement of `ctx` writes the rows of the constraints of the
/// table of the class row `table_oid`: a table of the main database that
/// has a class row. As for the class rows, a statement of the engine copies
/// or replays a database whose rows are stored as data already.
fn writes_rows_of(ctx: &CmdContext<'_>, table_oid: Option<i64>) -> bool {
    ctx.origin != CmdOrigin::Engine
        && ctx.database_id == MAIN_DB_ID
        && table_oid.is_some()
        && constraint_catalog(ctx.schema).is_some()
}

// ──────────────────────────────────────────────────────────────────────
// The constraints of the engine's schema
// ──────────────────────────────────────────────────────────────────────

/// The part of a table's schema that a constraint comes from.
#[derive(Clone, Copy)]
pub(crate) enum ConstraintSource<'a> {
    /// The primary key of a table whose primary key is the rowid.
    RowidPrimaryKey,
    /// A PRIMARY KEY or UNIQUE constraint.
    Unique(&'a UniqueSet),
    ForeignKey(&'a ForeignKey),
    Check(&'a CheckConstraint),
}

/// A stored constraint with its table: what the frontend shows of the
/// constraint is computed from the table.
pub(crate) struct CatalogConstraint<'a> {
    pub(crate) stored: &'a StoredConstraint,
    /// The namespace of the table.
    pub(crate) namespace: NamespaceId,
    pub(crate) table: Arc<BTreeTable>,
}

impl CatalogConstraint<'_> {
    /// The part of the table that the constraint comes from.
    pub(crate) fn source(&self, schema: &Schema) -> Option<ConstraintSource<'_>> {
        source_of(schema, self.stored, self.namespace, &self.table)
    }
}

/// The stored constraints of the tables of `schema` that the schema has, in
/// the order of their oids.
pub(crate) fn catalog_constraints(schema: &Schema) -> Vec<CatalogConstraint<'_>> {
    let (Some(classes), Some(constraints)) = (class_catalog(schema), constraint_catalog(schema))
    else {
        return Vec::new();
    };
    constraints
        .iter()
        .filter_map(|stored| {
            let (namespace, table) = table_of(schema, classes, stored.table_oid)?;
            Some(CatalogConstraint {
                stored,
                namespace,
                table,
            })
        })
        .collect()
}

/// The namespace and the table of the class row with the oid `oid`.
fn table_of(
    schema: &Schema,
    classes: &ClassCatalog,
    oid: i64,
) -> Option<(NamespaceId, Arc<BTreeTable>)> {
    let class = classes.get_by_oid(oid)?;
    let table = schema.get_btree_table(class.relnamespace, class.engine_name.as_deref()?)?;
    Some((class.relnamespace, table))
}

/// The part of `table` of `namespace` that the stored constraint `stored` of
/// the table comes from, as the module documentation says. None when the
/// table has no such part.
pub(crate) fn source_of<'t>(
    schema: &Schema,
    stored: &StoredConstraint,
    namespace: NamespaceId,
    table: &'t BTreeTable,
) -> Option<ConstraintSource<'t>> {
    let named = |name: Option<&str>| name == Some(stored.name.as_str());
    match stored.kind {
        ConstraintKind::Check => table_checks(schema, table)
            .into_iter()
            .find(|check| named(check.name.as_deref()))
            .map(ConstraintSource::Check),
        ConstraintKind::ForeignKey => table
            .foreign_keys
            .iter()
            .find(|fk| named(fk.constraint_name.as_deref()))
            .map(|fk| ConstraintSource::ForeignKey(fk)),
        ConstraintKind::PrimaryKey | ConstraintKind::Unique => {
            let primary = stored.kind == ConstraintKind::PrimaryKey;
            let index = class_catalog(schema)?.get_by_oid(stored.index_oid)?;
            let Some(engine_name) = &index.engine_name else {
                return (primary && table.get_rowid_alias_column().is_some())
                    .then_some(ConstraintSource::RowidPrimaryKey);
            };
            let index = schema
                .get_indices(namespace, table.name.as_str())
                .find(|index| index.name.is(engine_name))?;
            let positions: Vec<usize> = index.columns.iter().map(|c| c.pos_in_table).collect();
            table
                .unique_sets
                .iter()
                .find(|set| {
                    crate::catalog::unique_set_is_primary_key(table, set) == primary
                        && set_positions(table, set).as_deref() == Some(positions.as_slice())
                })
                .map(ConstraintSource::Unique)
        }
    }
}

/// The CHECK constraints of `table` that belong to the table. The engine
/// also gives a table the CHECK constraints of the domain of each of its
/// columns, with the name of the domain constraint. In PostgreSQL those
/// constraints belong to the domain, so the table has no row for them.
fn table_checks<'t>(schema: &Schema, table: &'t BTreeTable) -> Vec<&'t CheckConstraint> {
    let domain_checks: Vec<(String, String)> = table
        .columns()
        .iter()
        .filter_map(|column| schema.column_domain_constraints(column).ok())
        .flat_map(|(_, checks)| checks)
        .filter_map(|check| Some((check.column?, check.name?)))
        .collect();
    table
        .check_constraints
        .iter()
        .filter(|check| {
            !domain_checks.iter().any(|(column, name)| {
                check
                    .column
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case(column))
                    && check.name.as_deref() == Some(name.as_str())
            })
        })
        .collect()
}

/// The positions in `table` of the columns of `set`. None when `table` does
/// not have one of them.
fn set_positions(table: &BTreeTable, set: &UniqueSet) -> Option<Vec<usize>> {
    set.columns
        .iter()
        .map(|column| table.get_column(&column.name).map(|(position, _)| position))
        .collect()
}

impl ConstraintSource<'_> {
    fn kind(self, table: &BTreeTable) -> ConstraintKind {
        match self {
            Self::RowidPrimaryKey => ConstraintKind::PrimaryKey,
            Self::Unique(set) if crate::catalog::unique_set_is_primary_key(table, set) => {
                ConstraintKind::PrimaryKey
            }
            Self::Unique(_) => ConstraintKind::Unique,
            Self::ForeignKey(_) => ConstraintKind::ForeignKey,
            Self::Check(_) => ConstraintKind::Check,
        }
    }
}

/// The same constraint as `old`, a constraint of a table, in `table`, the
/// table after a change. None when `table` does not have it.
fn same_source<'n>(
    old: ConstraintSource<'_>,
    table: &'n BTreeTable,
) -> Option<ConstraintSource<'n>> {
    match old {
        ConstraintSource::RowidPrimaryKey => table
            .get_rowid_alias_column()
            .map(|_| ConstraintSource::RowidPrimaryKey),
        ConstraintSource::Unique(old) => table
            .unique_sets
            .iter()
            .find(|set| {
                set.is_primary_key == old.is_primary_key
                    && set.columns.len() == old.columns.len()
                    && set
                        .columns
                        .iter()
                        .zip(&old.columns)
                        .all(|(new, old)| new.name.eq_ignore_ascii_case(&old.name))
            })
            .map(ConstraintSource::Unique),
        ConstraintSource::ForeignKey(old) => table
            .foreign_keys
            .iter()
            .find(|fk| fk.constraint_name == old.constraint_name)
            .map(|fk| ConstraintSource::ForeignKey(fk)),
        ConstraintSource::Check(old) => table
            .check_constraints
            .iter()
            .find(|check| check.name == old.name)
            .map(ConstraintSource::Check),
    }
}

/// `conkey` and `confkey` of the constraint `source` of `table`: the numbers
/// of the columns of the constraint, and of the columns of `parent` that a
/// foreign key references. A column that is not in its table is 0.
pub(crate) fn column_numbers(
    source: ConstraintSource<'_>,
    table: &BTreeTable,
    parent: Option<&BTreeTable>,
) -> (Option<Vec<i64>>, Option<Vec<i64>>) {
    match source {
        ConstraintSource::RowidPrimaryKey => (
            Some(numbers_of(
                Some(table),
                table
                    .primary_key_columns
                    .iter()
                    .map(|(name, _)| name.as_str()),
            )),
            None,
        ),
        ConstraintSource::Unique(set) => (
            Some(numbers_of(
                Some(table),
                set.columns.iter().map(|column| column.name.as_str()),
            )),
            None,
        ),
        ConstraintSource::ForeignKey(fk) => (
            Some(numbers_of(
                Some(table),
                fk.child_columns.iter().map(String::as_str),
            )),
            Some(numbers_of(parent, referenced_columns(fk, parent))),
        ),
        ConstraintSource::Check(check) => (check_column_numbers(&check.expr, table), None),
    }
}

/// The numbers of the columns `names` of `table`. A column that `table` does
/// not have, or any column when there is no `table`, is 0.
fn numbers_of<'a>(
    table: Option<&BTreeTable>,
    names: impl IntoIterator<Item = &'a str>,
) -> Vec<i64> {
    names
        .into_iter()
        .map(|name| {
            table
                .and_then(|table| table.get_column(name))
                .map_or(0, |(position, _)| position as i64 + 1)
        })
        .collect()
}

/// The names of the parent columns that foreign key `fk` references: the
/// columns its REFERENCES clause names, or the primary key of `parent` when
/// the clause names none. With no `parent` and no named columns, the list is
/// empty.
pub(crate) fn referenced_columns<'a>(
    fk: &'a ForeignKey,
    parent: Option<&'a BTreeTable>,
) -> Vec<&'a str> {
    if fk.parent_columns.is_empty() {
        parent.map_or_else(Vec::new, |parent| {
            parent
                .primary_key_columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect()
        })
    } else {
        fk.parent_columns.iter().map(String::as_str).collect()
    }
}

/// The conkey of a CHECK constraint with expression `expr` on `table`: the
/// numbers of the columns that `expr` uses, each once, in the order that
/// they first appear. None when `expr` uses no column. PostgreSQL's
/// StoreRelCheck sets conkey this way, so a CHECK written on one column but
/// that uses others lists them all.
/// `turso_core::schema::collect_column_dependencies_of_expr` does not fit:
/// it returns a set, which loses the order of first use.
fn check_column_numbers(expr: &ast::Expr, table: &BTreeTable) -> Option<Vec<i64>> {
    let mut numbers = Vec::new();
    push_check_column_numbers(expr, table, &mut numbers);
    (!numbers.is_empty()).then_some(numbers)
}

/// Adds to `numbers` the number of each column of `table` that `expr` uses
/// and that `numbers` does not hold yet, in the order in which PostgreSQL's
/// analyzed expression tree holds them.
fn push_check_column_numbers(expr: &ast::Expr, table: &BTreeTable, numbers: &mut Vec<i64>) {
    // FIXME(pg-catalog): PostgreSQL's make_row_comparison_op turns a row =
    // or <>, and make_row_distinct_op a row IS [NOT] DISTINCT FROM, into one
    // comparison per pair of fields. transformAExprIn does the same for each
    // row of an IN list. So the tree holds the columns pair by pair, and
    // conkey follows that order. A row <, <=, > or >= stays a RowCompareExpr
    // with the rows as written, and a row in a pair stays one record. An
    // expression tree with PostgreSQL types would give this order directly.
    let push_pairs = |lhs: &ast::Expr, rhs: &ast::Expr, numbers: &mut Vec<i64>| {
        let (ast::Expr::Parenthesized(lhs), ast::Expr::Parenthesized(rhs)) = (lhs, rhs) else {
            return false;
        };
        if lhs.len() < 2 || lhs.len() != rhs.len() {
            return false;
        }
        for (lhs, rhs) in lhs.iter().zip(rhs) {
            push_check_column_numbers(lhs, table, numbers);
            push_check_column_numbers(rhs, table, numbers);
        }
        true
    };
    walk_expr(expr, &mut |expr| {
        match expr {
            ast::Expr::Id(name)
            | ast::Expr::Qualified(_, name)
            | ast::Expr::DoublyQualified(_, _, name) => {
                if let Some((position, _)) = table.get_column(name.as_str()) {
                    let number = position as i64 + 1;
                    if !numbers.contains(&number) {
                        numbers.push(number);
                    }
                }
            }
            ast::Expr::Binary(
                lhs,
                ast::Operator::Equals
                | ast::Operator::NotEquals
                | ast::Operator::Is
                | ast::Operator::IsNot,
                rhs,
            ) if push_pairs(lhs, rhs, numbers) => return Ok(WalkControl::SkipChildren),
            ast::Expr::InList { lhs, rhs, .. }
                if matches!(&**lhs, ast::Expr::Parenthesized(fields) if fields.len() > 1) =>
            {
                for row in rhs {
                    if !push_pairs(lhs, row, numbers) {
                        push_check_column_numbers(lhs, table, numbers);
                        push_check_column_numbers(row, table, numbers);
                    }
                }
                return Ok(WalkControl::SkipChildren);
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })
    .expect("collecting the columns of a CHECK expression does not fail");
}

/// An index of a table that a foreign key can reference, as
/// [`foreign_key_index`] sees it.
#[derive(Debug, Clone)]
pub(crate) struct ReferencedIndex {
    pub(crate) oid: OidSource,
    pub(crate) primary: bool,
    /// The positions of the columns of a unique index without a WHERE
    /// clause and without an expression. None for any other index.
    pub(crate) columns: Option<Vec<usize>>,
}

/// The oid of the index that the new foreign key `fk` depends on, which
/// pg_constraint gives in conindid. `indexes` are the indexes of `parent`
/// in the order of their oids.
///
/// PostgreSQL chooses the index when it creates the foreign key. When the
/// foreign key names no columns, it is the primary key index
/// (transformFkeyGetPrimaryKey). Otherwise it is the first index in oid order
/// that is unique, has no WHERE clause and no expressions, and has the
/// referenced columns in any order (transformFkeyCheckAttrs).
fn foreign_key_index(
    indexes: &[ReferencedIndex],
    fk: &ForeignKey,
    parent: &BTreeTable,
) -> Option<OidSource> {
    if fk.parent_columns.is_empty() {
        return indexes
            .iter()
            .find(|index| index.primary)
            .map(|index| index.oid);
    }
    let mut wanted = fk
        .parent_columns
        .iter()
        .map(|name| parent.get_column(name).map(|(position, _)| position))
        .collect::<Option<Vec<usize>>>()?;
    wanted.sort_unstable();
    indexes
        .iter()
        .find(|index| {
            index.columns.as_ref().is_some_and(|columns| {
                let mut columns = columns.clone();
                columns.sort_unstable();
                columns == wanted
            })
        })
        .map(|index| index.oid)
}

/// The indexes of `parent`, the table of `namespace` with the class row
/// `parent_oid`, in the order of their oids, as [`foreign_key_index`] sees
/// them.
fn referenced_indexes(
    schema: &Schema,
    classes: &ClassCatalog,
    constraints: &ConstraintCatalog,
    namespace: NamespaceId,
    parent: &BTreeTable,
    parent_oid: i64,
) -> Vec<ReferencedIndex> {
    let is_primary_key_index = |oid: i64| {
        constraints.of_table(parent_oid).any(|constraint| {
            constraint.kind == ConstraintKind::PrimaryKey && constraint.index_oid == oid
        })
    };
    classes
        .indexes_of(parent_oid)
        .filter_map(|class| {
            let columns = match &class.engine_name {
                // The primary key index of a rowid table.
                None => vec![parent.get_rowid_alias_column()?.0],
                Some(engine_name) => {
                    let index = schema
                        .get_indices(namespace, parent.name.as_str())
                        .find(|index| index.name.is(engine_name))?;
                    if !index.unique
                        || index.where_clause.is_some()
                        || index.columns.iter().any(|column| column.expr.is_some())
                    {
                        return Some(ReferencedIndex {
                            oid: OidSource::Value(class.oid),
                            primary: false,
                            columns: None,
                        });
                    }
                    index
                        .columns
                        .iter()
                        .map(|column| column.pos_in_table)
                        .collect()
                }
            };
            Some(ReferencedIndex {
                oid: OidSource::Value(class.oid),
                primary: is_primary_key_index(class.oid),
                columns: Some(columns),
            })
        })
        .collect()
}

/// PostgreSQL's single-character code of a referential action.
pub(crate) fn ref_act_to_char(act: &RefAct) -> &'static str {
    match act {
        RefAct::NoAction => "a",
        RefAct::Restrict => "r",
        RefAct::Cascade => "c",
        RefAct::SetNull => "n",
        RefAct::SetDefault => "d",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_expression_names_its_constraint() {
        assert_eq!(check_expression(r#"{"conbin":16390}"#), Some(16390));
        for other in ["a > 0", "{}", r#"{"conbin":"x"}"#, r#"{"indexprs":16390}"#] {
            assert_eq!(check_expression(other), None, "{other}");
        }
    }

    #[test]
    fn an_array_of_column_numbers_has_braces() {
        assert_eq!(array_text(&[3, 1]), "{3,1}");
        assert_eq!(array_text(&[]), "{}");
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let row = |values: Vec<Value>| vec![values];
        let valid = row(vec![
            Value::from_i64(16390),
            Value::from_i64(16384),
            Value::build_text("t_a_check"),
            Value::build_text("c"),
            Value::from_i64(0),
            Value::from_i64(0),
        ]);
        let catalog = ConstraintCatalog::from_rows(&valid).unwrap();
        assert_eq!(
            catalog.get(16390).map(|constraint| constraint.kind),
            Some(ConstraintKind::Check)
        );
        for invalid in [
            vec![Value::from_i64(16390)],
            vec![
                Value::from_i64(16390),
                Value::from_i64(16384),
                Value::build_text("t_a_check"),
                Value::build_text("x"),
                Value::from_i64(0),
                Value::from_i64(0),
            ],
            vec![
                Value::from_i64(0),
                Value::from_i64(16384),
                Value::build_text("t_a_check"),
                Value::build_text("c"),
                Value::from_i64(0),
                Value::from_i64(0),
            ],
        ] {
            assert!(matches!(
                ConstraintCatalog::from_rows(&row(invalid)),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
