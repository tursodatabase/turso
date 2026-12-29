//! Building the foreign key shapes (`FkShape`) that the schema lacks.
//!
//! With `ForeignKeyConfig::build_missing_shapes`, a CREATE TABLE picks one
//! shape that the run must reach and the schema lacks, and builds it into
//! the new table. A shape that needs a table that does not exist yet, such
//! as the child in a cascade chain, gets that table first, and a later
//! CREATE TABLE completes it. Without the setting nothing here runs.

use std::collections::HashSet;

use crate::SqlGen;
use crate::ast::{ColumnDefStmt, TableConstraint};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::fk_shape::{FkShape, ShapeBuilder, missing_shapes};
use crate::generate::foreign_key::{
    FkOptions, NewTable, ParentKey, can_cross_type, declare_foreign_key, parent_key_candidates,
};
use crate::generate::stmt::choose_pg_type_name;
use crate::known_gap::KnownGap;
use crate::policy::Dialect;
use crate::schema::{DataType, FkAction, Schema};

/// With `ForeignKeyConfig::build_missing_shapes`, pick a shape that the run
/// must reach, the schema lacks, and CREATE TABLE builds.
pub(super) fn choose_missing_shape<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Option<FkShape> {
    let policy = generator.policy();
    if !policy.foreign_key_config.build_missing_shapes {
        return None;
    }
    let missing: Vec<FkShape> = missing_shapes(policy, generator.schema())
        .into_iter()
        .filter(|shape| shape.builder() == ShapeBuilder::CreateTable)
        .collect();
    ctx.choose(&missing).copied()
}

/// The database or schema of a new table that builds `shape`. Shapes are
/// built in the main database (SQLite) or the `public` schema
/// (PostgreSQL), so that their tables can reference each other. A
/// cross-schema reference goes from another schema to a parent in `public`,
/// when `public` has a table.
pub(super) fn shape_database<'a, C: Capabilities>(
    generator: &'a SqlGen<C>,
    ctx: &mut Context,
    shape: FkShape,
) -> Option<&'a str> {
    match shape {
        FkShape::CrossSchema => {
            let schema = generator.schema();
            if !schema.tables.iter().any(|t| t.database.is_none()) {
                return None;
            }
            let others: Vec<&str> = schema
                .attached_databases
                .iter()
                .map(String::as_str)
                .filter(|database| *database != "temp")
                .collect();
            ctx.choose(&others).copied()
        }
        FkShape::CompositeKey
        | FkShape::CompositePrimaryKeyParent
        | FkShape::CascadeChain
        | FkShape::RestrictCascadeSiblings
        | FkShape::SelfReference
        | FkShape::MutualReference
        | FkShape::SetDefaultChild
        | FkShape::CrossType
        | FkShape::DeferredChild
        | FkShape::TriggerOnKeyTable => None,
    }
}

/// Build `shape` into `table`. `recreated` says that `table` creates again
/// a parent that foreign keys reference, which a mutual reference uses.
pub(super) fn build_shape<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    shape: FkShape,
    table: &mut NewTable,
    recreated: bool,
) {
    match shape {
        FkShape::CompositeKey => build_composite_key(generator, ctx, table),
        FkShape::CompositePrimaryKeyParent => {
            build_composite_primary_key_parent(generator, ctx, table)
        }
        FkShape::CascadeChain => build_cascade_chain(generator, ctx, table),
        FkShape::RestrictCascadeSiblings => build_restrict_cascade_siblings(generator, ctx, table),
        FkShape::SelfReference => build_self_reference(generator, ctx, table),
        FkShape::MutualReference => build_mutual_reference(generator, ctx, table, recreated),
        FkShape::SetDefaultChild => build_set_default_child(generator, ctx, table),
        FkShape::CrossType => build_cross_type(generator, ctx, table),
        FkShape::DeferredChild => build_deferred_child(generator, ctx, table),
        FkShape::CrossSchema => build_cross_schema(generator, ctx, table),
        // A new table has no trigger; CREATE TRIGGER builds this shape
        // (`FkShape::builder`), and `choose_missing_shape` never picks it.
        FkShape::TriggerOnKeyTable => {}
    }
}

/// Reference a composite key, of an existing table or, when there is none,
/// a new composite UNIQUE constraint of the table itself.
fn build_composite_key<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let composite = |ctx: &mut Context, table: &NewTable| -> Vec<ParentKey> {
        parent_key_candidates(generator, ctx, table)
            .into_iter()
            .filter(|key| key.columns.len() > 1)
            .collect()
    };
    let mut keys = composite(ctx, table);
    if keys.is_empty() {
        add_composite_unique(generator, ctx, table);
        keys = composite(ctx, table);
    }
    reference_one_of(generator, ctx, table, keys, |_| {});
}

/// Reference a composite primary key, of an existing table or, when there
/// is none, of the table itself, which then gets one.
fn build_composite_primary_key_parent<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let composite_primary = |ctx: &mut Context, table: &NewTable| -> Vec<ParentKey> {
        parent_key_candidates(generator, ctx, table)
            .into_iter()
            .filter(|key| key.is_primary_key && key.columns.len() > 1)
            .collect()
    };
    let mut keys = composite_primary(ctx, table);
    if keys.is_empty() {
        make_composite_primary_key(generator, ctx, table);
        keys = composite_primary(ctx, table);
    }
    reference_one_of(generator, ctx, table, keys, |_| {});
}

/// Reference, with ON DELETE CASCADE, an existing table that is itself the
/// CASCADE child of another table. When there is no such table, reference
/// any existing table with CASCADE, so that a later table can complete the
/// chain.
fn build_cascade_chain<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let schema = generator.schema();
    let existing = existing_keys(generator, ctx, table);
    let (children, others): (Vec<ParentKey>, Vec<ParentKey>) = existing
        .into_iter()
        .partition(|key| is_cascade_child(schema, key));
    let keys = if children.is_empty() {
        others
    } else {
        children
    };
    reference_one_of(generator, ctx, table, keys, |options| {
        options.on_delete = Some(FkAction::Cascade);
    });
}

/// Give a parent that has a RESTRICT child or a CASCADE child, but not
/// both, the missing one. When there is no such parent, declare both to
/// one key.
fn build_restrict_cascade_siblings<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let schema = generator.schema();
    let mut half: Vec<(ParentKey, FkAction)> = existing_keys(generator, ctx, table)
        .into_iter()
        .filter_map(|key| {
            let actions = delete_actions_of_children(schema, &key);
            let restrict = actions.contains(&FkAction::Restrict);
            let cascade = actions.contains(&FkAction::Cascade);
            match (restrict, cascade) {
                (true, false) => Some((key, FkAction::Cascade)),
                (false, true) => Some((key, FkAction::Restrict)),
                (true, true) | (false, false) => None,
            }
        })
        .collect();
    if !half.is_empty() {
        let (parent, action) = half.swap_remove(ctx.gen_range(half.len()));
        let mut options = FkOptions::random(ctx, generator.policy(), schema, &parent);
        options.on_delete = Some(action);
        declare_foreign_key(generator, ctx, table, &parent, &mut options);
        return;
    }
    let keys = parent_key_candidates(generator, ctx, table);
    let Some(parent) = choose_key(ctx, keys) else {
        return;
    };
    for action in [FkAction::Restrict, FkAction::Cascade] {
        let mut options = FkOptions::random(ctx, generator.policy(), schema, &parent);
        options.on_delete = Some(action);
        declare_foreign_key(generator, ctx, table, &parent, &mut options);
    }
}

/// Reference a key of the table itself.
fn build_self_reference<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let own: Vec<ParentKey> = parent_key_candidates(generator, ctx, table)
        .into_iter()
        .filter(|key| table.owns(key))
        .collect();
    reference_one_of(generator, ctx, table, own, |_| {});
}

/// SQLite only. When `table` creates again a parent that foreign keys
/// reference, reference one of the tables that reference it. Otherwise
/// reference a table that does not exist yet, so that a later CREATE TABLE
/// creates it as such a parent.
fn build_mutual_reference<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
    recreated: bool,
) {
    let schema = generator.schema();
    if recreated {
        let referrers: Vec<ParentKey> = existing_keys(generator, ctx, table)
            .into_iter()
            .filter(|key| {
                schema
                    .table_in_database(&key.table, key.database.as_deref())
                    .is_some_and(|referrer| {
                        referrer.foreign_keys.iter().any(|fk| {
                            fk.parent_table == table.name
                                && fk.parent_database.as_deref() == table.database
                        })
                    })
            })
            .collect();
        reference_one_of(generator, ctx, table, referrers, |_| {});
        return;
    }
    let mut taken = schema.table_names_in_database(table.database);
    taken.insert(table.name.to_string());
    let parent = ParentKey {
        database: table.database.map(str::to_string),
        table: ctx.gen_unique_name(generator.policy(), "tbl", &taken),
        columns: vec![(
            ctx.gen_unique_name(generator.policy(), "col", &HashSet::new()),
            DataType::Integer,
        )],
        is_primary_key: false,
    };
    let mut options = FkOptions::random(ctx, generator.policy(), schema, &parent);
    declare_foreign_key(generator, ctx, table, &parent, &mut options);
}

/// Reference any key with ON DELETE SET DEFAULT.
fn build_set_default_child<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let keys = parent_key_candidates(generator, ctx, table);
    reference_one_of(generator, ctx, table, keys, |options| {
        options.on_delete = Some(FkAction::SetDefault);
    });
}

/// Reference a key with a column whose type a child column can differ
/// from, with child columns of other types. While the policy avoids
/// [`KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite`],
/// a key of the table itself is a candidate only when it is the rowid:
/// `declare_foreign_key` gives the other ones child columns of the parent
/// types.
fn build_cross_type<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let policy = generator.policy();
    let gap = KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite;
    let mut keys: Vec<ParentKey> = parent_key_candidates(generator, ctx, table)
        .into_iter()
        .filter(|key| {
            key.columns
                .iter()
                .any(|(_, data_type)| can_cross_type(policy.dialect, *data_type))
        })
        .collect();
    if policy.avoids(gap) {
        let count = keys.len();
        keys.retain(|key| !table.owns(key) || key.is_rowid());
        if keys.len() < count {
            ctx.record_avoided_gap(gap);
        }
    }
    reference_one_of(generator, ctx, table, keys, |options| {
        options.cross_type = true;
    });
}

/// SQLite only. Reference any key with a DEFERRABLE INITIALLY DEFERRED
/// foreign key.
fn build_deferred_child<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let keys = parent_key_candidates(generator, ctx, table);
    reference_one_of(generator, ctx, table, keys, |options| {
        options.deferred = true;
    });
}

/// PostgreSQL only. Reference a key of a table in another schema.
fn build_cross_schema<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let keys: Vec<ParentKey> = parent_key_candidates(generator, ctx, table)
        .into_iter()
        .filter(|key| key.database.as_deref() != table.database)
        .collect();
    reference_one_of(generator, ctx, table, keys, |_| {});
}

/// Declare a foreign key of `table` to one of `keys`, picked with the RNG,
/// with random actions that `adjust` may change. Nothing when `keys` is
/// empty.
fn reference_one_of<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
    keys: Vec<ParentKey>,
    adjust: impl FnOnce(&mut FkOptions),
) {
    let Some(parent) = choose_key(ctx, keys) else {
        return;
    };
    let mut options = FkOptions::random(ctx, generator.policy(), generator.schema(), &parent);
    adjust(&mut options);
    declare_foreign_key(generator, ctx, table, &parent, &mut options);
}

fn choose_key(ctx: &mut Context, mut keys: Vec<ParentKey>) -> Option<ParentKey> {
    let index = ctx.gen_range(keys.len());
    (index < keys.len()).then(|| keys.swap_remove(index))
}

/// The keys of existing tables that `table` can reference.
fn existing_keys<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &NewTable,
) -> Vec<ParentKey> {
    parent_key_candidates(generator, ctx, table)
        .into_iter()
        .filter(|key| !table.owns(key))
        .collect()
}

/// Whether the table of `key` has a foreign key with ON DELETE CASCADE to
/// another existing table.
fn is_cascade_child(schema: &Schema, key: &ParentKey) -> bool {
    schema
        .table_in_database(&key.table, key.database.as_deref())
        .is_some_and(|child| {
            child.foreign_keys.iter().any(|fk| {
                fk.on_delete == FkAction::Cascade
                    && schema.parent_of(fk).is_some()
                    && (fk.parent_table != child.name || fk.parent_database != child.database)
            })
        })
}

/// The ON DELETE actions of the foreign keys that reference the table of
/// `key`.
fn delete_actions_of_children(schema: &Schema, key: &ParentKey) -> Vec<FkAction> {
    schema
        .tables
        .iter()
        .flat_map(|t| &t.foreign_keys)
        .filter(|fk| fk.parent_table == key.table && fk.parent_database == key.database)
        .map(|fk| fk.on_delete)
        .collect()
}

/// Add a UNIQUE constraint on two columns of `table`.
fn add_composite_unique<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    while key_eligible_columns(table).len() < 2 {
        add_integer_column(generator, ctx, table);
    }
    let eligible = key_eligible_columns(table);
    let key = ctx.subsequence(&eligible, 2..=2);
    table.constraints.push(TableConstraint::Unique(key));
}

/// Replace the single-column primary key of `table` with a PRIMARY KEY
/// constraint on that column and another one, in table order. SQLite then
/// has no INTEGER PRIMARY KEY (rowid alias) column.
fn make_composite_primary_key<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let Some(first) = table.columns.iter().position(|c| c.primary_key) else {
        return;
    };
    let first_name = table.columns[first].name.clone();
    let others = |table: &NewTable| -> Vec<String> {
        key_eligible_columns(table)
            .into_iter()
            .filter(|name| *name != first_name)
            .collect()
    };
    if others(table).is_empty() {
        add_integer_column(generator, ctx, table);
    }
    let others = others(table);
    let Some(second) = ctx.choose(&others).cloned() else {
        return;
    };
    table.columns[first].primary_key = false;
    let mut key = vec![first_name, second];
    let position = |name: &String| table.columns.iter().position(|c| &c.name == name);
    key.sort_by_key(position);
    table.constraints.push(TableConstraint::PrimaryKey(key));
}

/// The columns of `table` that a key can use: not generated.
fn key_eligible_columns(table: &NewTable) -> Vec<String> {
    table
        .columns
        .iter()
        .filter(|c| c.generated.is_none())
        .map(|c| c.name.clone())
        .collect()
}

/// Add a plain INTEGER column to `table`, for a key that lacks columns.
fn add_integer_column<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let policy = generator.policy();
    let name = ctx.gen_unique_name(policy, "col", &table.col_names);
    table.col_names.insert(name.clone());
    let type_name = match policy.dialect {
        Dialect::Sqlite => None,
        Dialect::Postgres => choose_pg_type_name(ctx, DataType::Integer, policy),
    };
    table.columns.push(ColumnDefStmt {
        name,
        data_type: DataType::Integer,
        type_name,
        primary_key: false,
        not_null: false,
        unique: false,
        default: None,
        check: None,
        generated: None,
        references: None,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{CreateTableStmt, Stmt, TriggerStmt};
    use crate::generate::stmt::pg_format_type;
    use crate::known_gap::AvoidedGaps;
    use crate::policy::{Policy, StmtWeights};
    use crate::schema::{ColumnDef, ForeignKey, Table, Trigger};
    use crate::{Full, SchemaBuilder};

    /// The table that `stmt` creates, as introspection would report it.
    fn table_from_create(stmt: &CreateTableStmt, dialect: Dialect) -> Table {
        let (database, name) = match stmt.table.split_once('.') {
            Some((database, name)) => (Some(database.to_string()), name),
            None if stmt.temporary.is_some() => (Some("temp".to_string()), stmt.table.as_str()),
            None => (None, stmt.table.as_str()),
        };
        let composite_primary_key: Vec<String> = stmt
            .constraints
            .iter()
            .find_map(|c| match c {
                TableConstraint::PrimaryKey(key) => Some(key.clone()),
                TableConstraint::Unique(_) | TableConstraint::ForeignKey { .. } => None,
            })
            .unwrap_or_default();
        let columns = stmt
            .columns
            .iter()
            .map(|c| {
                let mut column = ColumnDef::new(&c.name, c.data_type);
                if c.primary_key || composite_primary_key.contains(&c.name) {
                    column = column.primary_key();
                }
                if c.unique {
                    column = column.unique();
                }
                if let (Dialect::Postgres, Some(type_name)) = (dialect, c.type_name) {
                    column = column.declared_type(pg_format_type(type_name));
                }
                column
            })
            .collect();
        let mut table = Table::new(name, columns);
        table.database = database.clone();
        let foreign_key =
            |columns: Vec<String>, references: &crate::ast::ForeignKeyClause| ForeignKey {
                columns,
                parent_database: match dialect {
                    Dialect::Sqlite => database.clone(),
                    Dialect::Postgres => references.parent_schema.clone(),
                },
                parent_table: references.parent_table.clone(),
                parent_columns: references.parent_columns.clone(),
                on_delete: references.on_delete.unwrap_or(FkAction::NoAction),
                on_update: references.on_update.unwrap_or(FkAction::NoAction),
                deferred: references.deferred,
            };
        for column in &stmt.columns {
            if let Some(references) = &column.references {
                let fk = foreign_key(vec![column.name.clone()], references);
                table.foreign_keys.push(fk);
            }
        }
        for constraint in &stmt.constraints {
            match constraint {
                TableConstraint::PrimaryKey(key) | TableConstraint::Unique(key) => {
                    table.unique_keys.push(key.clone());
                }
                TableConstraint::ForeignKey {
                    columns,
                    references,
                } => {
                    let fk = foreign_key(columns.clone(), references);
                    table.foreign_keys.push(fk);
                }
            }
        }
        table
    }

    /// Generate `count` CREATE TABLE, DROP TABLE and CREATE TRIGGER
    /// statements with foreign keys on, apply them to a schema, and return
    /// the shapes that the run must reach and that the schema never had.
    fn unreached_shapes(
        dialect: Dialect,
        avoided_gaps: AvoidedGaps,
        seed: u64,
        count: usize,
    ) -> Vec<FkShape> {
        let mut policy = Policy::default()
            .with_dialect(dialect)
            .with_foreign_keys()
            .with_stmt_weights(StmtWeights {
                select: 0,
                create_table: 3,
                drop_table: 1,
                create_trigger: 1,
                ..StmtWeights::select_only()
            });
        policy.avoided_gaps = avoided_gaps;
        let mut schema = match dialect {
            Dialect::Sqlite => SchemaBuilder::new().database("temp").database("aux"),
            Dialect::Postgres => SchemaBuilder::new().database("auth").database("billing"),
        }
        .build();
        let mut unreached = FkShape::applying_to(policy.dialect);
        let mut ctx = Context::new_with_seed(seed);
        for _ in 0..count {
            let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy.clone());
            match generator.statement(&mut ctx) {
                Ok(Stmt::CreateTable(stmt)) => {
                    schema.tables.push(table_from_create(&stmt, dialect))
                }
                Ok(Stmt::DropTable(stmt)) => {
                    schema.tables.retain(|t| t.qualified_name() != stmt.table);
                }
                Ok(Stmt::CreateTrigger(stmt)) => {
                    let mut trigger = Trigger::new(stmt.name, stmt.table);
                    for body_stmt in &stmt.body {
                        let written = match body_stmt {
                            TriggerStmt::Insert(insert) => &insert.table,
                            TriggerStmt::Update(update) => &update.table,
                            TriggerStmt::Delete(delete) => &delete.table,
                            TriggerStmt::Select(_) => continue,
                        };
                        let unqualified = written.rsplit('.').next().unwrap_or(written);
                        trigger = trigger.with_written_table(unqualified);
                    }
                    schema.triggers.push(if stmt.temporary {
                        trigger.in_database("temp")
                    } else {
                        trigger
                    });
                }
                other => panic!(
                    "seed {seed}: expected CREATE TABLE, DROP TABLE or CREATE TRIGGER, got {other:?}"
                ),
            }
            unreached.retain(|shape| !shape.is_present(&schema, dialect));
        }
        unreached
    }

    #[test]
    fn every_required_shape_is_built_within_a_bounded_number_of_statements() {
        let runs = [
            (Dialect::Sqlite, AvoidedGaps::all()),
            (Dialect::Sqlite, AvoidedGaps::none()),
            (Dialect::Postgres, AvoidedGaps::all()),
        ];
        for (dialect, avoided_gaps) in runs {
            for seed in 0..10 {
                let unreached = unreached_shapes(dialect, avoided_gaps.clone(), seed, 30);
                assert!(
                    unreached.is_empty(),
                    "{dialect:?}, seed {seed}: never reached {unreached:?}"
                );
            }
        }
    }
}
