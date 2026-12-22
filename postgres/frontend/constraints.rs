//! The rows of `pg_constraint`: one for each PRIMARY KEY, UNIQUE, FOREIGN
//! KEY, CHECK and NOT NULL constraint of a table.
//!
//! `pg_constraint` is a catalog of [`crate::catalog_table`]. A statement
//! that creates a table, adds a constraint or adds a NOT NULL column inserts
//! a row in its stored table with the next oid of the database, and a
//! statement that drops a table, or a column with constraints, deletes the
//! rows. The load of the
//! schema state reads the rows into a [`ConstraintCatalog`], which
//! `pg_get_constraintdef`, `pg_depend` and the statements that change a
//! table read.
//!
//! A row says all that the catalog shows of a constraint. `conkey` and
//! `confkey` have the numbers of the columns. The number of a column is its
//! position in the table, so a statement that drops a column writes the new
//! numbers.
//!
//! `conbin` is of the type `pg_node_tree` in PostgreSQL: a form that only
//! the server reads, and that `pg_get_expr` prints. The engine keeps the
//! expression of a CHECK in the SQL of the table, and changes that SQL when
//! a column gets a new name. So the stored form here only names the
//! constraint: `{"conbin":<oid>}`. `pg_get_expr` reads the form with
//! [`check_expression`] and prints the expression that the CHECK of that
//! name has now. The translator names each CHECK and each foreign key, so a
//! constraint of the engine has the name of its row.
//!
//! Stored values are in the text form of the built-in rows.
//!
//! CREATE DOMAIN stores the rows of the constraints of the domain too, with
//! the text of a CHECK condition in `conbin`. The [`ConstraintCatalog`] holds
//! only the constraints of tables; the catalog of types holds those of domains.
//!
//! The engine keeps no name for a NOT NULL constraint. Only the row of the
//! constraint has its name.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use turso_core::ast::{self, RefAct};
use turso_core::dialect::{AddColumn, AddConstraint, ChangeColumn, CreateTable, DropColumn};
use turso_core::schema::{BTreeTable, CheckConstraint, ForeignKey, Schema, Table};
use turso_core::{
    AnalyzedExpression, CatalogApply, CmdContext, Connection, Insn, LimboError, NamespaceId,
    Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::errcodes::{ERRCODE_DUPLICATE_OBJECT, ERRCODE_UNIQUE_VIOLATION};
use turso_pg_catalog::{CatalogTable, PgConstraint};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::translator::available_object_name;

use crate::catalog_array::parse_text_array_of_integers;
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_oid_reference, emit_text_around_oid, CatalogWriter, Duplicates};
use crate::classes::{class_catalog, RelationClass};
use crate::depends::{
    self, column_dependencies, Dependency, DependencyKind, ExpressionUses, ObjectAddress, Oid,
};
use crate::error::sqlstate_error;
use crate::indexes::NewIndex;
use crate::namespace::namespace_oid;
use crate::ruleutils::{print_stored_expression, PrintMode};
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

/// `contype`: what a constraint is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey,
    Check,
    NotNull,
}

impl ConstraintKind {
    /// `contype`.
    fn letter(self) -> u8 {
        match self {
            ConstraintKind::PrimaryKey => b'p',
            ConstraintKind::Unique => b'u',
            ConstraintKind::ForeignKey => b'f',
            ConstraintKind::Check => b'c',
            ConstraintKind::NotNull => b'n',
        }
    }

    fn of_letter(letter: u8) -> Option<Self> {
        [
            ConstraintKind::PrimaryKey,
            ConstraintKind::Unique,
            ConstraintKind::ForeignKey,
            ConstraintKind::Check,
            ConstraintKind::NotNull,
        ]
        .into_iter()
        .find(|kind| kind.letter() == letter)
    }
}

/// A constraint of a table: what its row of `pg_constraint` says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Constraint {
    oid: i64,
    pub(crate) name: String,
    /// `connamespace`: the oid of the schema of the table.
    pub(crate) namespace_oid: i64,
    kind: ConstraintKind,
    /// `conrelid`: the oid of the table.
    pub(crate) table_oid: i64,
    /// `conindid`: the oid of the index of a PRIMARY KEY or UNIQUE
    /// constraint, or of the index of the columns that a foreign key
    /// references. 0 for a CHECK and a NOT NULL.
    index_oid: i64,
    /// `conkey`: the numbers of the columns of the constraint.
    columns: Vec<i64>,
    reference: Option<Reference>,
}

/// What a foreign key references, and what it does when the referenced row
/// changes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reference {
    /// `confrelid`: the oid of the referenced table.
    table_oid: i64,
    /// `confkey`: the numbers of the referenced columns.
    columns: Vec<i64>,
    /// `confupdtype` and `confdeltype`: the letters of the actions.
    on_update: u8,
    on_delete: u8,
    /// `condeferrable` and `condeferred`: the engine has only DEFERRABLE
    /// INITIALLY DEFERRED.
    deferred: bool,
}

/// The constraints of the tables of a database, by oid: the rows of the
/// stored table of `pg_constraint`.
#[derive(Debug, Clone, Default)]
pub(crate) struct ConstraintCatalog {
    by_oid: BTreeMap<i64, Constraint>,
}

impl ConstraintCatalog {
    /// The catalog of `rows`, the rows that [`schema_state_query`] read.
    pub(crate) fn from_rows(rows: &[Vec<Value>]) -> Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            let constraint = constraint_from_row(row)?;
            catalog.by_oid.insert(constraint.oid, constraint);
        }
        Ok(catalog)
    }

    /// The constraints in the order of their oids, which is the order in
    /// which they were created.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Constraint> {
        self.by_oid.values()
    }

    pub(crate) fn get(&self, oid: i64) -> Option<&Constraint> {
        self.by_oid.get(&oid)
    }

    /// The constraints of the table with the oid `table_oid`.
    fn of_table(&self, table_oid: i64) -> impl Iterator<Item = &Constraint> {
        self.iter()
            .filter(move |constraint| constraint.table_oid == table_oid)
    }
}

/// The constraints of the database of `schema`, None when the schema state
/// is not loaded.
pub(crate) fn constraint_catalog(schema: &Schema) -> Option<&ConstraintCatalog> {
    Some(&schema_state(schema)?.constraints)
}

/// The query that reads the rows of the constraints of tables in the stored
/// table of `pg_constraint`, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgConstraint::NAME)
        .then(|| {
            format!(
                "SELECT oid, conname, connamespace, contype, condeferred, conrelid, conindid, confrelid, confupdtype, confdeltype, conkey, confkey FROM {} WHERE contypid = 0",
                PgConstraint::NAME
            )
        })
}

/// The constraint of `row`, a row that [`schema_state_query`] read. Stored
/// rows are input from disk, so an invalid row is corruption.
fn constraint_from_row(row: &[Value]) -> Result<Constraint> {
    let corrupt = || {
        LimboError::Corrupt(format!(
            "{} has an invalid row: {row:?}",
            PgConstraint::NAME
        ))
    };
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(value)) => Some(*value),
        _ => None,
    };
    let numbers = |value: &Value| match value {
        Value::Null => Some(Vec::new()),
        Value::Text(text) => parse_text_array_of_integers(text.as_str())?
            .iter()
            .map(Value::as_int)
            .collect(),
        _ => None,
    };
    let [oid, Value::Text(name), namespace_oid, kind, deferred, table_oid, index_oid, referenced_table_oid, on_update, on_delete, columns, referenced_columns] =
        row
    else {
        return Err(corrupt());
    };
    let letter = |value: &Value| match value {
        Value::Text(text) => match text.as_str().as_bytes() {
            [letter] => Some(*letter),
            _ => None,
        },
        _ => None,
    };
    let kind = letter(kind)
        .and_then(ConstraintKind::of_letter)
        .ok_or_else(corrupt)?;
    let oid = integer(oid).filter(|oid| *oid > 0).ok_or_else(corrupt)?;
    let table_oid = integer(table_oid)
        .filter(|oid| *oid > 0)
        .ok_or_else(corrupt)?;
    let reference = if kind == ConstraintKind::ForeignKey {
        Some(Reference {
            table_oid: integer(referenced_table_oid).ok_or_else(corrupt)?,
            columns: numbers(referenced_columns).ok_or_else(corrupt)?,
            on_update: letter(on_update).ok_or_else(corrupt)?,
            on_delete: letter(on_delete).ok_or_else(corrupt)?,
            deferred: integer(deferred).ok_or_else(corrupt)? != 0,
        })
    } else {
        None
    };
    Ok(Constraint {
        oid,
        name: name.as_str().to_string(),
        namespace_oid: integer(namespace_oid).ok_or_else(corrupt)?,
        kind,
        table_oid,
        index_oid: integer(index_oid).ok_or_else(corrupt)?,
        columns: numbers(columns).ok_or_else(corrupt)?,
        reference,
    })
}

/// Emits the rows of the CHECK constraints of the new table `table`, whose
/// oid is in `table_oid_reg`. PostgreSQL makes them before the constraints
/// that have an index.
pub(crate) fn emit_new_table_checks(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateTable<'_>,
    table_oid_reg: usize,
) -> Result<()> {
    let mut names: Vec<&str> = Vec::new();
    for check in &table.table.check_constraints {
        let constraint = check_constraint(table.namespace, table.table, check);
        let uses = crate::catalog::check_uses(ctx, table.namespace, table.table, &check.expr)?;
        // PostgreSQL has this message for two CHECK constraints, and the
        // one of `refuse_repeated_name` for the other kinds.
        if names.contains(&constraint.name.as_str()) {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_OBJECT,
                format!("check constraint \"{}\" already exists", constraint.name),
                None,
            ));
        }
        names.push(check.name.as_deref().expect("checked by check_constraint"));
        let regs = OidRegs::of_table(program, table_oid_reg);
        emit_new_constraint(program, ctx, constraint, regs, uses)?;
    }
    Ok(())
}

/// Emits the rows of the NOT NULL constraints of the new table `table`,
/// whose oid is in `table_oid_reg`, and returns their names. PostgreSQL
/// makes them after the CHECK constraints and before the constraints that
/// have an index. `schema_names` has the names of the constraints of the
/// schema of the table.
pub(crate) fn emit_new_table_not_nulls(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateTable<'_>,
    table_oid_reg: usize,
    schema_names: &crate::catalog::ConstraintNames,
) -> Result<Vec<String>> {
    let is_check = |name: &str| {
        table
            .table
            .check_constraints
            .iter()
            .any(|check| check.name.as_deref() == Some(name))
    };
    let mut names: Vec<String> = Vec::new();
    let mut written_names: Vec<&str> = Vec::new();
    for (position, written) in new_table_not_nulls(table) {
        let column = table.table.columns()[position].name.as_str();
        let name = match written {
            Some(name) => {
                // PostgreSQL compares a name that the statement wrote with
                // the names that the statement wrote for the NOT NULL
                // constraints before it (AddRelationNotNullConstraints).
                // The unique index of pg_constraint refuses a name of
                // another constraint that the table has by now.
                refuse_repeated_name(&written_names, name, table.written_name.as_str())?;
                if names.iter().any(|earlier| earlier == name) || is_check(name) {
                    return Err(sqlstate_error(
                        ERRCODE_UNIQUE_VIOLATION,
                        "duplicate key value violates unique constraint \"pg_constraint_conrelid_contypid_conname_index\"",
                        None,
                    ));
                }
                written_names.push(name);
                name.to_string()
            }
            None => available_object_name(
                table.written_name.as_str(),
                Some(column),
                "not_null",
                |name| {
                    Ok::<_, LimboError>(
                        schema_names.contains_key(name)
                            || is_check(name)
                            || names.iter().any(|earlier| earlier == name),
                    )
                },
            )?,
        };
        let constraint = not_null_constraint(table.namespace, name.clone(), position);
        let regs = OidRegs::of_table(program, table_oid_reg);
        emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default())?;
        names.push(name);
    }
    Ok(names)
}

/// Emits the row of the NOT NULL constraint of the column that `ALTER TABLE
/// ADD COLUMN` adds to the table `class`, when the column has one.
pub(crate) fn emit_added_column_not_null(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &AddColumn<'_>,
    class: &RelationClass,
) -> Result<()> {
    let Some(written) = not_null_of_definition(column.definition) else {
        return Ok(());
    };
    let position = column.table.columns().len() - 1;
    let name = match written {
        Some(name) => {
            crate::classes::refuse_constraint_name_of_table(
                ctx,
                column.namespace,
                column.table,
                name,
            )?;
            name.to_string()
        }
        None => default_not_null_name(
            ctx,
            column.namespace,
            class,
            column.table.columns()[position].name.as_str(),
        )?,
    };
    let constraint = not_null_constraint(column.namespace, name, position);
    let table_oid_reg = emit_oid(program, class.oid);
    let regs = OidRegs::of_table(program, table_oid_reg);
    emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default())
}

/// Emits the new row of the NOT NULL constraint that SET NOT NULL gives `column` of the
/// table `class`. A column that has the constraint keeps its row.
pub(crate) fn emit_set_not_null(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &ChangeColumn<'_>,
    class: &RelationClass,
) -> Result<()> {
    if not_null_of_column(ctx.schema, class, column.column_index).is_some() {
        return Ok(());
    }
    let name = default_not_null_name(
        ctx,
        column.namespace,
        class,
        column.table.columns()[column.column_index].name.as_str(),
    )?;
    let constraint = not_null_constraint(column.namespace, name, column.column_index);
    let table_oid_reg = emit_oid(program, class.oid);
    let regs = OidRegs::of_table(program, table_oid_reg);
    emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default())
}

/// Emits the delete of the row of the NOT NULL constraint that DROP NOT NULL takes from
/// `column` of the table `class`, if it has one.
pub(crate) fn emit_drop_not_null(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &ChangeColumn<'_>,
    class: &RelationClass,
) -> Result<()> {
    match not_null_of_column(ctx.schema, class, column.column_index) {
        Some(constraint) => emit_drop_constraints(program, ctx.schema, vec![constraint.oid]),
        None => Ok(()),
    }
}

/// The NOT NULL constraint of the column at `position` of the table `class`.
fn not_null_of_column<'a>(
    schema: &'a Schema,
    class: &RelationClass,
    position: usize,
) -> Option<&'a Constraint> {
    constraint_catalog(schema)
        .expect("a table with a class row has its constraints in the schema state")
        .of_table(class.oid)
        .find(|constraint| {
            constraint.kind == ConstraintKind::NotNull
                && constraint.columns == [position as i64 + 1]
        })
}

/// The name of a new NOT NULL constraint of the column `column` of the table `class` when the
/// statement writes none, such as `t_s_not_null`. No constraint of the schema has the name.
fn default_not_null_name(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    class: &RelationClass,
    column: &str,
) -> Result<String> {
    let schema_names =
        crate::catalog::constraint_names(&ctx.connection.current_schema(), namespace);
    available_object_name(&class.relname, Some(column), "not_null", |name| {
        Ok::<_, LimboError>(schema_names.contains_key(name))
    })
}

/// Emits the row of the PRIMARY KEY or UNIQUE constraint with the name
/// `name` of the table of `namespace` whose oid is in `table_oid_reg`.
/// `index` is the index of the constraint, and `index_oid_reg` holds its
/// oid.
pub(crate) fn emit_new_key(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table_oid_reg: usize,
    index: &NewIndex,
    index_oid_reg: usize,
) -> Result<()> {
    let constraint = Constraint {
        oid: 0,
        name: name.to_string(),
        namespace_oid: namespace_oid(namespace),
        kind: if index.primary {
            ConstraintKind::PrimaryKey
        } else {
            ConstraintKind::Unique
        },
        table_oid: 0,
        index_oid: 0,
        columns: key_columns(index)
            .iter()
            .map(|column| *column as i64 + 1)
            .collect(),
        reference: None,
    };
    let regs = OidRegs {
        table: table_oid_reg,
        index: index_oid_reg,
        referenced_table: emit_oid(program, 0),
    };
    emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default())
}

/// Emits the rows of the foreign keys of the new table `table`, whose oid
/// is in `table_oid_reg`. `keys` has the index of each PRIMARY KEY and
/// UNIQUE constraint of the table in the order of their oids, with the
/// register of the oid and the name of the constraint. `not_null_names` has
/// the names of the NOT NULL constraints of the table. PostgreSQL makes the
/// foreign keys after the other constraints.
pub(crate) fn emit_new_table_foreign_keys(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateTable<'_>,
    table_oid_reg: usize,
    keys: &[(String, NewIndex, usize)],
    not_null_names: &[String],
) -> Result<()> {
    let mut names: Vec<&str> = table
        .table
        .check_constraints
        .iter()
        .filter_map(|check| check.name.as_deref())
        .chain(not_null_names.iter().map(String::as_str))
        .chain(keys.iter().map(|(name, _, _)| name.as_str()))
        .collect();
    for fk in &table.table.foreign_keys {
        let name = foreign_key_name(fk);
        refuse_repeated_name(&names, name, table.written_name.as_str())?;
        names.push(name);
        // A table that the schema does not have yet is the new table.
        let parent = ctx
            .schema
            .get_btree_table(fk.parent_namespace, fk.parent_table.as_str());
        let (referenced, regs) = match &parent {
            Some(parent) => {
                let (parent_oid, index_oid) = stored_parent(ctx.schema, fk, parent);
                let regs = OidRegs {
                    table: table_oid_reg,
                    index: emit_oid(program, index_oid),
                    referenced_table: emit_oid(program, parent_oid),
                };
                (parent.as_ref(), regs)
            }
            None => {
                let own_keys = keys
                    .iter()
                    .map(|(_, index, oid_reg)| (*oid_reg, index.primary, key_columns(index)));
                let index = referenced_index(own_keys, fk, table.table);
                let regs = OidRegs {
                    table: table_oid_reg,
                    index: index.unwrap_or_else(|| emit_oid(program, 0)),
                    referenced_table: table_oid_reg,
                };
                (table.table, regs)
            }
        };
        let constraint = foreign_key_constraint(table.namespace, table.table, fk, referenced);
        emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default())?;
    }
    Ok(())
}

/// Emits the row of the constraint that `ALTER TABLE ADD CONSTRAINT` adds
/// to the table with the oid `table_oid`. `key` has the index of a new
/// UNIQUE constraint and the register of its oid.
pub(crate) fn emit_added_constraint(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    added: &AddConstraint<'_>,
    table_oid: i64,
    key: Option<(&NewIndex, usize)>,
) -> Result<()> {
    let name = added
        .constraint_name
        .expect("the PostgreSQL translator names each constraint that it adds");
    let table = added.table;
    let table_oid_reg = emit_oid(program, table_oid);
    if let Some((index, index_oid_reg)) = key {
        return emit_new_key(
            program,
            ctx,
            added.namespace,
            name,
            table_oid_reg,
            index,
            index_oid_reg,
        );
    }
    if let Some(fk) = table
        .foreign_keys
        .iter()
        .find(|fk| fk.constraint_name.as_deref() == Some(name))
    {
        let parent = ctx
            .schema
            .get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
            .expect("core checks that the table of a new foreign key exists");
        let (parent_oid, index_oid) = stored_parent(ctx.schema, fk, &parent);
        let regs = OidRegs {
            table: table_oid_reg,
            index: emit_oid(program, index_oid),
            referenced_table: emit_oid(program, parent_oid),
        };
        // A key of the table to itself references the table with the key.
        let referenced = if parent_oid == table_oid {
            table
        } else {
            parent.as_ref()
        };
        let constraint = foreign_key_constraint(added.namespace, table, fk, referenced);
        return emit_new_constraint(program, ctx, constraint, regs, ExpressionUses::default());
    }
    let check = table
        .check_constraints
        .iter()
        .find(|check| check.name.as_deref() == Some(name))
        .expect("a new constraint without an index is a foreign key or a CHECK of the table");
    let regs = OidRegs::of_table(program, table_oid_reg);
    let constraint = check_constraint(added.namespace, table, check);
    let uses = crate::catalog::check_uses(ctx, added.namespace, table, &check.expr)?;
    emit_new_constraint(program, ctx, constraint, regs, uses)
}

/// Emits the deletion of the rows of the constraints of the table with the
/// oid `table_oid`, which the statement drops.
/// The engine refuses to drop a table that a foreign key of another table
/// references, so no other row names the table.
pub(crate) fn emit_dropped_table(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
) -> Result<()> {
    let Some(constraints) = constraint_catalog(schema) else {
        return Ok(());
    };
    let oids = constraints
        .of_table(table_oid)
        .map(|constraint| constraint.oid)
        .collect();
    emit_drop_constraints(program, schema, oids)
}

/// Follows the drop of a column of a table. `column.table` is the table
/// without the column. The rows of the foreign keys and the CHECK
/// constraints that the engine dropped with the column go away, and so does
/// the row of the NOT NULL constraint of the column. The columns
/// after the dropped one have new numbers, so the constraints of the table,
/// and the foreign keys that reference it, get their new `conkey` and
/// `confkey`.
pub(crate) fn emit_dropped_column(
    program: &mut ProgramBuilder,
    schema: &Schema,
    column: &DropColumn<'_>,
) -> Result<()> {
    let (Some(constraints), Some(classes)) = (constraint_catalog(schema), class_catalog(schema))
    else {
        return Ok(());
    };
    let (Some(table_class), Some(old_table)) = (
        classes.get_by_name(column.namespace, column.name),
        schema.get_btree_table(column.namespace, column.name),
    ) else {
        return Ok(());
    };
    let table_oid = table_class.oid;
    let new_table = column.table;
    // The new numbers of the columns `numbers` of the old table.
    let new_numbers = |numbers: &[i64]| -> Vec<i64> {
        numbers
            .iter()
            .filter_map(|number| {
                let name = old_table.columns()[*number as usize - 1].name.as_str();
                let (position, _) = new_table.get_column(name)?;
                Some(position as i64 + 1)
            })
            .collect()
    };
    let mut dropped = Vec::new();
    let mut changed = Vec::new();
    for constraint in constraints.iter() {
        let of_table = constraint.table_oid == table_oid;
        let references_table = constraint
            .reference
            .as_ref()
            .is_some_and(|reference| reference.table_oid == table_oid);
        if !of_table && !references_table {
            continue;
        }
        // The engine refuses to drop a column of a PRIMARY KEY or UNIQUE
        // constraint. A foreign key and a CHECK have the name of their row.
        let name = Some(constraint.name.as_str());
        let stays = !of_table
            || match constraint.kind {
                ConstraintKind::PrimaryKey | ConstraintKind::Unique => true,
                ConstraintKind::ForeignKey => new_table
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.constraint_name.as_deref() == name),
                ConstraintKind::Check => new_table
                    .check_constraints
                    .iter()
                    .any(|check| check.name.as_deref() == name),
                ConstraintKind::NotNull => constraint.columns != [column.column_index as i64 + 1],
            };
        if !stays {
            dropped.push(constraint.oid);
            continue;
        }
        let mut new = constraint.clone();
        if of_table {
            new.columns = new_numbers(&constraint.columns);
        }
        if let Some(reference) = new.reference.as_mut().filter(|_| references_table) {
            reference.columns = new_numbers(&reference.columns);
        }
        if new != *constraint {
            changed.push(new);
        }
    }
    emit_drop_constraints(program, schema, dropped)?;
    if changed.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgConstraint>())?;
    for constraint in changed {
        let oid_reg = emit_oid(program, constraint.oid);
        let row = writer.seek_row(program, oid_reg, missing_row(constraint.oid));
        writer.update(
            program,
            &row,
            &[CONKEY_COLUMN, CONFKEY_COLUMN],
            Duplicates::Refuse,
            |program| {
                emit_numbers(program, &constraint.columns, row.column(CONKEY_COLUMN));
                if let Some(reference) = &constraint.reference {
                    emit_numbers(program, &reference.columns, row.column(CONFKEY_COLUMN));
                }
            },
        );
        emit_catalog_apply(program, ConstraintColumnsSet { constraint }, vec![]);
    }
    Ok(())
}

/// `conindid` of the row of the foreign key `fk` of the table `child` of
/// `namespace`: the oid of the index that the key depends on. None when the
/// key has no row or no index.
pub(crate) fn foreign_key_index_oid(
    schema: &Schema,
    namespace: NamespaceId,
    child: &BTreeTable,
    fk: &ForeignKey,
) -> Option<i64> {
    let child_oid = crate::catalog::stored_relation_oid(schema, namespace, child.name.as_str())?;
    constraint_catalog(schema)?
        .of_table(child_oid)
        .find(|constraint| {
            constraint.kind == ConstraintKind::ForeignKey
                && Some(constraint.name.as_str()) == fk.constraint_name.as_deref()
        })
        .map(|constraint| constraint.index_oid)
        .filter(|oid| *oid != 0)
}

/// A table CHECK's condition, as pg_get_expr prints `conbin`. None when no
/// table CHECK has that oid.
pub(crate) fn check_expression_text(
    conn: &Connection,
    oid: i64,
    mode: PrintMode,
) -> Option<Result<String>> {
    let schema = conn.current_schema();
    let constraint = constraint_catalog(&schema)?.get(oid)?;
    if constraint.kind != ConstraintKind::Check {
        return None;
    }
    let (namespace, table) = table_by_oid(&schema, constraint.table_oid)?;
    check_text(conn, constraint, namespace, &table, mode)
}

/// The definition of the constraint with the oid `oid`, as
/// pg_get_constraintdef, with a CHECK printed in `mode`. None when no
/// constraint has that oid. Fails with 0A000 when the CHECK cannot be printed.
pub(crate) fn constraint_definition(
    conn: &Connection,
    oid: i64,
    mode: PrintMode,
) -> Result<Option<String>> {
    let schema = conn.current_schema();
    let Some(constraint) = constraint_catalog(&schema).and_then(|catalog| catalog.get(oid)) else {
        return domain_constraint_definition(conn, oid, mode);
    };
    let Some((namespace, table)) = table_by_oid(&schema, constraint.table_oid) else {
        return Ok(None);
    };
    let columns = column_list(&table, &constraint.columns);
    Ok(Some(match constraint.kind {
        ConstraintKind::PrimaryKey => format!("PRIMARY KEY ({columns})"),
        ConstraintKind::Unique => format!("UNIQUE ({columns})"),
        ConstraintKind::Check => {
            match check_text(conn, constraint, namespace, &table, mode).transpose()? {
                Some(condition) => format!("CHECK ({condition})"),
                None => return Ok(None),
            }
        }
        ConstraintKind::NotNull => format!("NOT NULL {columns}"),
        ConstraintKind::ForeignKey => {
            let reference = constraint
                .reference
                .as_ref()
                .expect("a foreign key has a reference");
            // The engine refuses to drop a table that a foreign key
            // references, so the referenced table exists.
            let parent_class = class_catalog(&schema)
                .and_then(|classes| classes.get_by_oid(reference.table_oid))
                .expect("the table that a foreign key references has a class row");
            let (_, parent) = table_by_oid(&schema, reference.table_oid)
                .expect("the table that a foreign key references is in the schema");
            let mut definition = format!(
                "FOREIGN KEY ({columns}) REFERENCES {}({})",
                crate::catalog::class_name(conn, &schema, parent_class),
                column_list(&parent, &reference.columns)
            );
            for (clause, action) in [
                ("ON UPDATE", reference.on_update),
                ("ON DELETE", reference.on_delete),
            ] {
                if let Some(action) = action_sql(action) {
                    definition.push_str(&format!(" {clause} {action}"));
                }
            }
            definition
        }
    }))
}

/// The definition of a constraint of a domain. None for other oids.
fn domain_constraint_definition(
    conn: &Connection,
    oid: i64,
    mode: PrintMode,
) -> Result<Option<String>> {
    crate::catalog::domain_check_text(conn, oid, mode)
        .transpose()
        .map(|found| {
            found.map(|check| match check {
                Some(condition) => format!("CHECK ({condition})"),
                None => "NOT NULL".to_string(),
            })
        })
}

/// The registers that hold the oids that a new row refers to. A statement
/// that creates a table has the oid of the table, and of its indexes, only
/// in a register.
struct OidRegs {
    table: usize,
    /// Holds 0 for a constraint without an index.
    index: usize,
    /// Holds 0 for a constraint that is not a foreign key.
    referenced_table: usize,
}

impl OidRegs {
    /// The registers of a constraint that has no index and references no
    /// table. `table` holds the oid of its table.
    fn of_table(program: &mut ProgramBuilder, table: usize) -> Self {
        Self {
            table,
            index: emit_oid(program, 0),
            referenced_table: emit_oid(program, 0),
        }
    }
}
/// Emits the insert of the row of `constraint` with the next oid of the
/// database, and the change of the schema state. The registers of `regs`
/// hold the other oids of the row, in the place of those of `constraint`.
fn emit_new_constraint(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    constraint: Constraint,
    regs: OidRegs,
    uses: ExpressionUses,
) -> Result<()> {
    let oid_reg = emit_constraint_row(
        program,
        ctx,
        NewRow {
            name: &constraint.name,
            namespace_oid: constraint.namespace_oid,
            contype: constraint.kind.letter(),
            columns: &constraint.columns,
            reference: constraint.reference.as_ref(),
            domain_check: None,
        },
        &regs,
        None,
    )?;
    emit_new_constraint_dependencies(program, ctx.schema, &constraint, oid_reg, &regs, uses)?;
    emit_catalog_apply(
        program,
        ConstraintCreated { constraint },
        vec![oid_reg, regs.table, regs.index, regs.referenced_table],
    );
    Ok(())
}

/// Emits the row of a constraint of the domain whose oid is in
/// `domain_oid_reg`, as `domainAddConstraint` makes it: a NOT NULL when
/// `check` is None, else a CHECK with the condition `check`. The constraint
/// depends on the domain. Returns the register of the oid of the row.
pub(crate) fn emit_new_domain_constraint(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    name: &str,
    namespace_oid: i64,
    check: Option<&str>,
    domain_oid_reg: usize,
    uses: ExpressionUses,
) -> Result<usize> {
    let zero_reg = emit_oid(program, 0);
    let regs = OidRegs {
        table: zero_reg,
        index: zero_reg,
        referenced_table: zero_reg,
    };
    let oid_reg = emit_constraint_row(
        program,
        ctx,
        NewRow {
            name,
            namespace_oid,
            contype: if check.is_some() { b'c' } else { b'n' },
            columns: &[],
            reference: None,
            domain_check: check,
        },
        &regs,
        Some(domain_oid_reg),
    )?;
    let address = ObjectAddress::constraint(Oid::Register(oid_reg));
    let of_domain = Dependency {
        dependent: address,
        referenced: ObjectAddress::of_type(Oid::Register(domain_oid_reg)),
        kind: DependencyKind::Auto,
    };
    // A domain CHECK uses no column, so the table oid is never read.
    let uses = uses.dependencies(address, Oid::Value(0), DependencyKind::Normal);
    depends::emit_dependencies(program, ctx.schema, std::iter::once(of_domain).chain(uses))?;
    Ok(oid_reg)
}

/// The values of a new row of `pg_constraint` that are not oids in registers.
struct NewRow<'a> {
    name: &'a str,
    namespace_oid: i64,
    contype: u8,
    /// `conkey`.
    columns: &'a [i64],
    reference: Option<&'a Reference>,
    /// The condition of a CHECK of a domain.
    domain_check: Option<&'a str>,
}

/// Emits the insert of `row` with the next oid of the database. The
/// registers of `regs` hold its other oids, and `domain_oid_reg` the oid of
/// its domain, None for a constraint of a table. Returns the register of
/// the oid of the row.
fn emit_constraint_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    constraint: NewRow<'_>,
    regs: &OidRegs,
    domain_oid_reg: Option<usize>,
) -> Result<usize> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgConstraint>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    let oid_reg = row.rowid;
    program.emit_insn(Insn::String8 {
        value: constraint.name.to_string(),
        dest: row.column(CONNAME_COLUMN),
    });
    let reference = constraint.reference;
    let deferred = reference.is_some_and(|reference| reference.deferred);
    // A constraint that is not a foreign key has a space in the columns of
    // the actions, as in PostgreSQL.
    let action = |action: fn(&Reference) -> u8| reference.map_or(b' ', action);
    let letters = [
        (CONTYPE_COLUMN, constraint.contype),
        (CONFUPDTYPE_COLUMN, action(|reference| reference.on_update)),
        (CONFDELTYPE_COLUMN, action(|reference| reference.on_delete)),
        // MATCH SIMPLE is the only match type that the frontend accepts.
        (CONFMATCHTYPE_COLUMN, action(|_| b's')),
    ];
    for (column, letter) in letters {
        program.emit_insn(Insn::String8 {
            value: char::from(letter).to_string(),
            dest: row.column(column),
        });
    }
    let integers = [
        (CONNAMESPACE_COLUMN, constraint.namespace_oid),
        (CONDEFERRABLE_COLUMN, i64::from(deferred)),
        (CONDEFERRED_COLUMN, i64::from(deferred)),
        (CONENFORCED_COLUMN, 1),
        (CONVALIDATED_COLUMN, 1),
        (CONPARENTID_COLUMN, 0),
        (CONISLOCAL_COLUMN, 1),
        (CONINHCOUNT_COLUMN, 0),
        // PostgreSQL sets connoinherit for each constraint that is not a
        // CHECK or a NOT NULL.
        (
            CONNOINHERIT_COLUMN,
            i64::from(!matches!(constraint.contype, b'c' | b'n')),
        ),
        (CONPERIOD_COLUMN, 0),
    ];
    for (column, value) in integers {
        program.emit_int(value, row.column(column));
    }
    let zero_reg = emit_oid(program, 0);
    for (column, src_reg) in [
        (CONRELID_COLUMN, regs.table),
        (CONTYPID_COLUMN, domain_oid_reg.unwrap_or(zero_reg)),
        (CONINDID_COLUMN, regs.index),
        (CONFRELID_COLUMN, regs.referenced_table),
    ] {
        program.emit_insn(Insn::Copy {
            src_reg,
            dst_reg: row.column(column),
            extra_amount: 0,
        });
    }
    emit_numbers(program, constraint.columns, row.column(CONKEY_COLUMN));
    if let Some(reference) = reference {
        emit_numbers(program, &reference.columns, row.column(CONFKEY_COLUMN));
    }
    // FIXME(pg-catalog): conpfeqop, conppeqop and conffeqop of a foreign
    // key have the oids of the equality operators of its columns in
    // pg_operator. The frontend does not give the columns of a table the
    // types of pg_type yet, so the three columns are NULL.
    match constraint.domain_check {
        Some(check) => {
            let (before, after) = crate::catalog::stored_domain_check_around_oid(check);
            emit_text_around_oid(program, before, oid_reg, after, row.column(CONBIN_COLUMN));
        }
        // The statement has the oid only in a register, so the text names the constraint.
        None if constraint.contype == b'c' => {
            emit_oid_reference(program, "conbin", oid_reg, row.column(CONBIN_COLUMN))
        }
        None => {}
    }
    writer.insert(program, &row);
    Ok(oid_reg)
}

/// Emits the rows of pg_depend of the new constraint `constraint`, whose
/// oid is in `oid_reg`. The registers of `regs` hold the other oids.
fn emit_new_constraint_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    constraint: &Constraint,
    oid_reg: usize,
    regs: &OidRegs,
    uses: ExpressionUses,
) -> Result<()> {
    let address = ObjectAddress::constraint(Oid::Register(oid_reg));
    let index = ObjectAddress::relation(Oid::Register(regs.index));
    let mut dependencies = Vec::new();
    // The index of a PRIMARY KEY or UNIQUE constraint is a part of the
    // constraint.
    if matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
    ) {
        dependencies.push(Dependency {
            dependent: index,
            referenced: address,
            kind: DependencyKind::Internal,
        });
    }
    dependencies.extend(column_dependencies(
        address,
        Oid::Register(regs.table),
        constraint.columns.clone(),
        DependencyKind::Auto,
    ));
    if let Some(reference) = &constraint.reference {
        dependencies.extend(column_dependencies(
            address,
            Oid::Register(regs.referenced_table),
            reference.columns.clone(),
            DependencyKind::Normal,
        ));
    }
    dependencies.extend(uses.dependencies(
        address,
        Oid::Register(regs.table),
        DependencyKind::Normal,
    ));
    depends::emit_dependencies(program, schema, dependencies)?;
    if constraint.reference.is_none() {
        return Ok(());
    }
    // A foreign key depends on the index of the key that it references.
    // The register of the index holds 0 when the key has no index.
    let no_index = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: regs.index,
        target_pc: no_index,
        jump_if_null: true,
    });
    depends::emit_dependencies(
        program,
        schema,
        [Dependency {
            dependent: address,
            referenced: index,
            kind: DependencyKind::Normal,
        }],
    )?;
    program.preassign_label_to_next_insn(no_index);
    Ok(())
}

/// Emits the deletion of the rows of the constraints with the oids `oids`,
/// and of their rows in pg_depend.
pub(crate) fn emit_drop_constraints(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: Vec<i64>,
) -> Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgConstraint>())?;
    for oid in &oids {
        let oid_reg = emit_oid(program, *oid);
        let row = writer.seek_row(program, oid_reg, missing_row(*oid));
        writer.delete(program, &row);
    }
    depends::emit_delete_dependencies_of(program, schema, i64::from(PgConstraint::OID), &oids)?;
    emit_catalog_apply(program, ConstraintsDropped { oids }, vec![]);
    Ok(())
}

fn missing_row(oid: i64) -> String {
    format!("{} has no row for the constraint {oid}", PgConstraint::NAME)
}

/// Emits `oid` into a new register.
fn emit_oid(program: &mut ProgramBuilder, oid: i64) -> usize {
    let reg = program.alloc_register();
    program.emit_int(oid, reg);
    reg
}

/// Emits `numbers`, a value of `conkey` or `confkey`, into the register
/// `dest`: NULL when there is no number, as in PostgreSQL.
fn emit_numbers(program: &mut ProgramBuilder, numbers: &[i64], dest: usize) {
    if numbers.is_empty() {
        program.emit_insn(Insn::Null {
            dest,
            dest_end: None,
        });
        return;
    }
    program.emit_insn(Insn::String8 {
        value: numbers_text(numbers),
        dest,
    });
}

/// An int2 array as PostgreSQL prints it: `{1,2}`.
fn numbers_text(numbers: &[i64]) -> String {
    let numbers: Vec<String> = numbers.iter().map(i64::to_string).collect();
    format!("{{{}}}", numbers.join(","))
}

/// A constraint that the statement created. The values are its oid, the oid
/// of its table, the oid of its index and the oid of the table that it
/// references.
#[derive(Debug)]
struct ConstraintCreated {
    constraint: Constraint,
}

/// The constraints with the oids `oids`, which the statement dropped.
#[derive(Debug)]
struct ConstraintsDropped {
    oids: Vec<i64>,
}

/// A constraint whose `conkey` or `confkey` the statement changed.
#[derive(Debug)]
struct ConstraintColumnsSet {
    constraint: Constraint,
}

impl ConstraintCreated {
    fn apply_to(&self, constraints: &mut ConstraintCatalog, values: &[Value]) -> Result<()> {
        let [Some(oid), Some(table_oid), Some(index_oid), Some(referenced_table_oid)] =
            [0, 1, 2, 3].map(|position| values.get(position).and_then(Value::as_int))
        else {
            return Err(LimboError::InternalError(
                "a created constraint carries four oids".to_string(),
            ));
        };
        let mut constraint = self.constraint.clone();
        constraint.oid = oid;
        constraint.table_oid = table_oid;
        constraint.index_oid = index_oid;
        if let Some(reference) = &mut constraint.reference {
            reference.table_oid = referenced_table_oid;
        }
        constraints.by_oid.insert(oid, constraint);
        Ok(())
    }
}

impl ConstraintsDropped {
    fn apply_to(&self, constraints: &mut ConstraintCatalog, _values: &[Value]) -> Result<()> {
        for oid in &self.oids {
            constraints.by_oid.remove(oid);
        }
        Ok(())
    }
}

impl ConstraintColumnsSet {
    fn apply_to(&self, constraints: &mut ConstraintCatalog, _values: &[Value]) -> Result<()> {
        constraints
            .by_oid
            .insert(self.constraint.oid, self.constraint.clone());
        Ok(())
    }
}

macro_rules! apply_to_constraint_catalog {
    ($($change:ty),* $(,)?) => {
        $(
            impl CatalogApply for $change {
                fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
                    change_schema_state(schema, |state| {
                        self.apply_to(Arc::make_mut(&mut state.constraints), values)
                    })
                }
            }
        )*
    };
}

apply_to_constraint_catalog!(ConstraintCreated, ConstraintsDropped, ConstraintColumnsSet);

/// The row of the CHECK constraint `check` of `table`, without its oids.
fn check_constraint(
    namespace: NamespaceId,
    table: &BTreeTable,
    check: &CheckConstraint,
) -> Constraint {
    let name = check
        .name
        .clone()
        .expect("the PostgreSQL translator names each CHECK constraint");
    Constraint {
        oid: 0,
        name,
        namespace_oid: namespace_oid(namespace),
        kind: ConstraintKind::Check,
        table_oid: 0,
        index_oid: 0,
        columns: crate::catalog::check_column_numbers(&check.expr, table),
        reference: None,
    }
}

/// The columns of the new table `table` that have a NOT NULL constraint, in
/// the order of the columns: the position of each column, with the name that
/// the statement wrote for the constraint. The translator writes NOT NULL on
/// a serial column, an identity column and each PRIMARY KEY column. A column
/// whose domain is NOT NULL has no constraint of its own.
// FIXME(pg-not-null): PostgreSQL makes the constraint of a column that only a
// PRIMARY KEY table constraint makes NOT NULL after the other constraints, in
// the order of the key. With `CREATE TABLE t (a int, b int NOT NULL, PRIMARY
// KEY (a))` it makes t_b_not_null first. The translator writes the same NOT
// NULL for `a` as for `b`, so the order here is a, b. A mark in the AST for a
// NOT NULL that a key implies replaces this.
fn new_table_not_nulls<'a>(table: &CreateTable<'a>) -> Vec<(usize, Option<&'a str>)> {
    let ast::CreateTableBody::ColumnsAndConstraints { columns, .. } = table.body else {
        // The columns of CREATE TABLE AS have no constraints.
        return Vec::new();
    };
    let not_nulls: Vec<(usize, Option<&str>)> = columns
        .iter()
        .filter_map(|column| {
            let written = not_null_of_definition(column)?;
            let (position, _) = table
                .table
                .get_column(column.col_name.as_str())
                .expect("a column of the statement is a column of the table");
            Some((position, written))
        })
        .collect();
    for (name, _) in &table.table.primary_key_columns {
        let (position, _) = table
            .table
            .get_column(name)
            .expect("a column of the key is a column of the table");
        assert!(
            not_nulls.iter().any(|(column, _)| *column == position),
            "the translator writes NOT NULL on the PRIMARY KEY column {name}"
        );
    }
    not_nulls
}

/// The NOT NULL constraint of the column `definition`: None when the column
/// has none, and the name of the constraint when the statement wrote one.
/// The PostgreSQL translator writes at most one NOT NULL for a column.
fn not_null_of_definition(definition: &ast::ColumnDefinition) -> Option<Option<&str>> {
    definition
        .constraints
        .iter()
        .find(|constraint| {
            matches!(
                constraint.constraint,
                ast::ColumnConstraint::NotNull {
                    nullable: false,
                    ..
                }
            )
        })
        .map(|constraint| constraint.name.as_ref().map(ast::Name::as_str))
}

/// The row of the NOT NULL constraint with the name `name` of the column at
/// `position` of a table of `namespace`, without its oids.
fn not_null_constraint(namespace: NamespaceId, name: String, position: usize) -> Constraint {
    Constraint {
        oid: 0,
        name,
        namespace_oid: namespace_oid(namespace),
        kind: ConstraintKind::NotNull,
        table_oid: 0,
        index_oid: 0,
        columns: vec![position as i64 + 1],
        reference: None,
    }
}

/// The row of the foreign key `fk` of `table`, which references the table
/// `referenced`, without its oids.
fn foreign_key_constraint(
    namespace: NamespaceId,
    table: &BTreeTable,
    fk: &ForeignKey,
    referenced: &BTreeTable,
) -> Constraint {
    let numbers = |table: &BTreeTable, names: &mut dyn Iterator<Item = &str>| -> Vec<i64> {
        names
            .map(|name| {
                let (position, _) = table
                    .get_column(name)
                    .expect("core checks that the columns of a foreign key exist");
                position as i64 + 1
            })
            .collect()
    };
    let action = |action: &RefAct| match action {
        RefAct::NoAction => b'a',
        RefAct::Restrict => b'r',
        RefAct::Cascade => b'c',
        RefAct::SetNull => b'n',
        RefAct::SetDefault => b'd',
    };
    Constraint {
        oid: 0,
        name: foreign_key_name(fk).to_string(),
        namespace_oid: namespace_oid(namespace),
        kind: ConstraintKind::ForeignKey,
        table_oid: 0,
        index_oid: 0,
        columns: numbers(table, &mut fk.child_columns.iter().map(String::as_str)),
        reference: Some(Reference {
            table_oid: 0,
            columns: numbers(
                referenced,
                &mut crate::catalog::referenced_columns(fk, Some(referenced)).into_iter(),
            ),
            on_update: action(&fk.on_update),
            on_delete: action(&fk.on_delete),
            deferred: fk.deferred,
        }),
    }
}

fn foreign_key_name(fk: &ForeignKey) -> &str {
    fk.constraint_name
        .as_deref()
        .expect("the PostgreSQL translator names each foreign key")
}

/// Refuses `name` for a constraint of the new table `table` when one of
/// `names`, the names of its other constraints, is the same.
fn refuse_repeated_name(names: &[&str], name: &str, table: &str) -> Result<()> {
    if names.contains(&name) {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("constraint \"{name}\" for relation \"{table}\" already exists"),
            None,
        ));
    }
    Ok(())
}

/// The oid of `parent`, the table that the foreign key `fk` references, and
/// the oid of the index that the key depends on, 0 when there is none.
fn stored_parent(schema: &Schema, fk: &ForeignKey, parent: &Arc<BTreeTable>) -> (i64, i64) {
    let parent_oid =
        crate::catalog::stored_relation_oid(schema, fk.parent_namespace, parent.name.as_str())
            .unwrap_or(0);
    let indexes =
        crate::catalog::catalog_indexes_of(schema, fk.parent_namespace, parent, parent_oid);
    let keys = indexes
        .iter()
        .filter_map(|index| Some((index.oid, index.primary, index.plain_unique_key()?)));
    (parent_oid, referenced_index(keys, fk, parent).unwrap_or(0))
}

/// The index of `parent` that the foreign key `fk` depends on, which
/// `conindid` gives. `keys` has each index of `parent` that is unique and
/// has no WHERE clause and no expression, in the order of their oids:
/// what names the index, whether it is the primary key, and the positions
/// of its columns.
///
/// PostgreSQL chooses the index when it creates the foreign key. When the
/// foreign key names no columns, it is the primary key index
/// (transformFkeyGetPrimaryKey). Otherwise it is the first index in oid
/// order that has the referenced columns in any order
/// (transformFkeyCheckAttrs).
fn referenced_index<T>(
    mut keys: impl Iterator<Item = (T, bool, Vec<usize>)>,
    fk: &ForeignKey,
    parent: &BTreeTable,
) -> Option<T> {
    if fk.parent_columns.is_empty() {
        return keys.find(|(_, primary, _)| *primary).map(|(id, _, _)| id);
    }
    let columns = fk
        .parent_columns
        .iter()
        .map(|name| parent.get_column(name).map(|(position, _)| position))
        .collect::<Option<BTreeSet<usize>>>()?;
    keys.find(|(_, _, key)| {
        key.len() == fk.parent_columns.len()
            && key.iter().copied().collect::<BTreeSet<usize>>() == columns
    })
    .map(|(id, _, _)| id)
}

/// The positions of the columns of `index`, the index of a PRIMARY KEY or
/// UNIQUE constraint, which has no expression.
fn key_columns(index: &NewIndex) -> Vec<usize> {
    index
        .columns
        .iter()
        .map(|column| {
            column
                .position
                .expect("the index of a constraint has no expression")
        })
        .collect()
}

fn table_by_oid(schema: &Schema, oid: i64) -> Option<(NamespaceId, Arc<BTreeTable>)> {
    let class = class_catalog(schema)?.get_by_oid(oid)?;
    let table = schema.get_btree_table(class.relnamespace, class.engine_name.as_deref()?)?;
    Some((class.relnamespace, table))
}

/// The names of the columns of `table` with the numbers `numbers`, as a
/// definition lists them.
fn column_list(table: &BTreeTable, numbers: &[i64]) -> String {
    numbers
        .iter()
        .map(|number| {
            let column = &table.columns()[*number as usize - 1];
            quote_identifier(&column.name)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The condition of `table`'s CHECK `constraint`, printed in `mode`. None when
/// the table has no CHECK of that name.
fn check_text(
    conn: &Connection,
    constraint: &Constraint,
    namespace: NamespaceId,
    table: &Arc<BTreeTable>,
    mode: PrintMode,
) -> Option<Result<String>> {
    let check = table
        .check_constraints
        .iter()
        .find(|check| check.name.as_deref() == Some(constraint.name.as_str()))?;
    let analyzed = Table::BTree(Arc::clone(table));
    Some(print_stored_expression(
        conn,
        namespace,
        AnalyzedExpression::Check(&analyzed),
        &check.expr,
        mode,
    ))
}

/// The SQL of the foreign key action with the letter `action`, None for NO
/// ACTION, which a definition does not show.
fn action_sql(action: u8) -> Option<&'static str> {
    match action {
        b'c' => Some("CASCADE"),
        b'n' => Some("SET NULL"),
        b'd' => Some("SET DEFAULT"),
        b'r' => Some("RESTRICT"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(kind: u8, columns: Value, referenced_columns: Value) -> Vec<Value> {
        vec![
            Value::from_i64(16390),
            Value::build_text("t_a_fkey"),
            Value::from_i64(2200),
            Value::build_text(char::from(kind).to_string()),
            Value::from_i64(0),
            Value::from_i64(16384),
            Value::from_i64(16386),
            Value::from_i64(16385),
            Value::build_text("c"),
            Value::build_text("a"),
            columns,
            referenced_columns,
        ]
    }

    fn foreign_key() -> Constraint {
        Constraint {
            oid: 16390,
            name: "t_a_fkey".to_string(),
            namespace_oid: 2200,
            kind: ConstraintKind::ForeignKey,
            table_oid: 16384,
            index_oid: 16386,
            columns: vec![2, 1],
            reference: Some(Reference {
                table_oid: 16385,
                columns: vec![1, 3],
                on_update: b'c',
                on_delete: b'a',
                deferred: false,
            }),
        }
    }

    #[test]
    fn a_row_reads_back_as_the_constraint_that_was_written() {
        let stored = row(b'f', Value::build_text("{2,1}"), Value::build_text("{1,3}"));
        assert_eq!(constraint_from_row(&stored).unwrap(), foreign_key());

        // A CHECK that names no column has NULL in conkey.
        let check = constraint_from_row(&row(b'c', Value::Null, Value::Null)).unwrap();
        assert_eq!(check.kind, ConstraintKind::Check);
        assert!(check.columns.is_empty());
        assert_eq!(check.reference, None);

        let not_null = constraint_from_row(&row(b'n', Value::build_text("{2}"), Value::Null));
        let not_null = not_null.unwrap();
        assert_eq!(not_null.kind, ConstraintKind::NotNull);
        assert_eq!(not_null.columns, [2]);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let valid = || row(b'f', Value::build_text("{2}"), Value::build_text("{1}"));
        let mut no_oid = valid();
        no_oid[0] = Value::from_i64(0);
        let mut no_table = valid();
        no_table[5] = Value::Null;
        let mut no_name = valid();
        no_name[1] = Value::Null;
        for invalid in [
            no_oid,
            no_table,
            no_name,
            row(b'x', Value::Null, Value::Null),
            row(b'f', Value::build_text("2"), Value::build_text("{1}")),
            row(b'f', Value::build_text("{2}"), Value::build_text("{x}")),
            row(b'p', Value::from_i64(2), Value::Null),
            valid()[..11].to_vec(),
        ] {
            assert!(
                matches!(constraint_from_row(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn the_changes_of_a_statement_reach_the_catalog() {
        let mut catalog = ConstraintCatalog::default();
        // The row has the oids that the statement read back, not those of
        // the constraint that it was made from.
        let created = ConstraintCreated {
            constraint: Constraint {
                oid: 0,
                table_oid: 0,
                index_oid: 0,
                reference: foreign_key().reference.map(|reference| Reference {
                    table_oid: 0,
                    ..reference
                }),
                ..foreign_key()
            },
        };
        let oids = [16390, 16384, 16386, 16385].map(Value::from_i64);
        created.apply_to(&mut catalog, &oids).unwrap();
        assert_eq!(catalog.get(16390), Some(&foreign_key()));
        assert!(created.apply_to(&mut catalog, &oids[..3]).is_err());

        let mut renumbered = foreign_key();
        renumbered.columns = vec![1];
        ConstraintColumnsSet {
            constraint: renumbered.clone(),
        }
        .apply_to(&mut catalog, &[])
        .unwrap();
        assert_eq!(catalog.of_table(16384).collect::<Vec<_>>(), [&renumbered]);

        ConstraintsDropped { oids: vec![16390] }
            .apply_to(&mut catalog, &[])
            .unwrap();
        assert_eq!(catalog.iter().count(), 0);
    }
}
