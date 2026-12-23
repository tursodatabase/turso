//! Foreign key generation: the foreign keys of a new table, the values that
//! INSERT, UPDATE and upsert write to key columns, and the schema questions
//! that DDL generation asks about foreign keys.
//!
//! Everything here follows `Policy::foreign_key_config`. With the default
//! config, no foreign keys are generated and values are drawn exactly as
//! without this module, so the generated SQL does not change.

use crate::SqlGen;
use crate::ast::{BinOp, ColumnDefStmt, Expr, ForeignKeyClause, Literal, TableConstraint};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::generate::literal::generate_literal;
use crate::generate::stmt::{
    changed_by_triggers, choose_pg_type_name, is_trigger_write_target, pg_format_type,
};
use crate::generate::typed::{
    child_type_holds_parent, foreign_key_child_type_name, generate_column_pg_literal,
    known_pg_type_name, pg_limited_type_names, pg_type_names, stored_literal_table_key,
    table_literal_key,
};
use crate::known_gap::KnownGap;
use crate::policy::{Dialect, ForeignKeyConfig, Policy};
use crate::schema::{
    ColumnDef, DataType, FkAction, ForeignKey, Schema, Table, repeated_index_matches,
};
use crate::trace::Origin;
use sql_gen_macros::trace_gen;
use std::collections::HashSet;

/// The columns of a key with their types, in key order.
type TypedKey = Vec<(String, DataType)>;

/// A table that is gone but that foreign keys still reference, with what
/// those foreign keys need of it when it is created again.
pub(super) struct DroppedParent {
    pub(super) name: String,
    /// The keys that the foreign keys name, each as column names and types.
    keys: Vec<TypedKey>,
    /// The types of the child columns of the first foreign key that names
    /// no parent columns and so references the primary key. Empty when no
    /// foreign key does so.
    primary_key: Vec<DataType>,
}

/// With `ForeignKeyConfig::recreate_parent_probability`, or always with
/// `force`, pick a table that is gone from `target_db` but that a foreign
/// key still references.
pub(super) fn choose_dropped_parent<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    target_db: Option<&str>,
    force: bool,
) -> Option<DroppedParent> {
    let probability = generator
        .policy()
        .foreign_key_config
        .recreate_parent_probability;
    if probability <= 0.0 && !force {
        return None;
    }
    let schema = generator.schema();
    let mut dropped: Vec<&str> = Vec::new();
    for fk in schema.tables.iter().flat_map(|t| &t.foreign_keys) {
        if fk.parent_database.as_deref() == target_db
            && schema
                .table_in_database(&fk.parent_table, target_db)
                .is_none()
            && !dropped.contains(&fk.parent_table.as_str())
        {
            dropped.push(&fk.parent_table);
        }
    }
    if dropped.is_empty() || !(force || ctx.gen_bool_with_prob(probability)) {
        return None;
    }
    // A child column with a checked type can have a deferred ON UPDATE
    // CASCADE key to the dropped table only because the old parent column
    // held values that it accepts (see `keep_strict_table_types`). The new
    // table can hold other values, so it is not created.
    let gap = KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite;
    if generator.policy().avoids(gap) {
        let candidates = dropped.len();
        dropped.retain(|name| !has_deferred_cascade_from_checked_type(schema, name, target_db));
        if dropped.len() < candidates {
            ctx.record_avoided_gap(gap);
        }
    }
    let name = (*ctx.choose(&dropped)?).to_string();
    let mut keys: Vec<TypedKey> = Vec::new();
    let mut primary_key: Vec<DataType> = Vec::new();
    for child in &schema.tables {
        let child_type = |column: &String| {
            child
                .columns
                .iter()
                .find(|c| &c.name == column)
                .map_or(DataType::Integer, |c| c.data_type)
        };
        for fk in &child.foreign_keys {
            if fk.parent_table != name || fk.parent_database.as_deref() != target_db {
                continue;
            }
            if fk.parent_columns.is_empty() {
                // One primary key cannot match foreign keys of different
                // widths, so the first foreign key decides.
                if primary_key.is_empty() {
                    primary_key = fk.columns.iter().map(child_type).collect();
                }
                continue;
            }
            let key: TypedKey = fk
                .parent_columns
                .iter()
                .zip(&fk.columns)
                .map(|(parent_column, child_column)| {
                    (parent_column.clone(), child_type(child_column))
                })
                .collect();
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    Some(DroppedParent {
        name,
        keys,
        primary_key,
    })
}

/// Whether a deferred foreign key with ON UPDATE CASCADE references the
/// table `name` in `database` from a child column with a checked type (see
/// [`has_checked_type`]).
fn has_deferred_cascade_from_checked_type(
    schema: &Schema,
    name: &str,
    database: Option<&str>,
) -> bool {
    schema.tables.iter().any(|child| {
        child.foreign_keys.iter().any(|fk| {
            fk.parent_table == name
                && fk.parent_database.as_deref() == database
                && fk.on_update == FkAction::Cascade
                && fk.deferred
                && child
                    .columns
                    .iter()
                    .any(|c| fk.columns.contains(&c.name) && has_checked_type(child, c))
        })
    })
}

/// Give a table that is created again the parent keys that the foreign keys
/// to it reference: a missing column is added, a single-column key becomes
/// UNIQUE, and a composite key becomes a UNIQUE constraint. When foreign
/// keys reference the primary key with more than one column, the primary
/// key becomes a PRIMARY KEY constraint of as many columns: the first
/// column, which is the INTEGER PRIMARY KEY, and new columns of the types
/// of the other child columns.
pub(super) fn add_recreated_parent_keys(
    ctx: &mut Context,
    table: &mut NewTable,
    parent: &DroppedParent,
) {
    let NewTable {
        columns,
        col_names,
        constraints,
        ..
    } = table;
    for key in &parent.keys {
        for (name, data_type) in key {
            if col_names.insert(name.clone()) {
                columns.push(key_column(name.clone(), *data_type));
            }
        }
        match key.as_slice() {
            [] => {}
            [(name, _)] => {
                if let Some(column) = columns.iter_mut().find(|c| &c.name == name) {
                    column.unique = true;
                    column.generated = None;
                }
            }
            _ => {
                let names: Vec<String> = key.iter().map(|(name, _)| name.clone()).collect();
                let exists = constraints
                    .iter()
                    .any(|c| matches!(c, TableConstraint::Unique(existing) if *existing == names));
                if !exists {
                    for column in columns.iter_mut().filter(|c| names.contains(&c.name)) {
                        column.generated = None;
                    }
                    constraints.push(TableConstraint::Unique(names));
                }
            }
        }
    }
    if parent.primary_key.len() > 1 {
        let first = columns
            .iter()
            .position(|c| c.primary_key)
            .expect("CREATE TABLE starts a table with its INTEGER PRIMARY KEY column");
        columns[first].primary_key = false;
        let mut key = vec![columns[first].name.clone()];
        for data_type in &parent.primary_key[1..] {
            let name = ctx.gen_unique_name("col", col_names);
            col_names.insert(name.clone());
            columns.push(key_column(name.clone(), *data_type));
            key.push(name);
        }
        constraints.push(TableConstraint::PrimaryKey(key));
    }
}

/// A plain column that a key of a table that is created again needs.
fn key_column(name: String, data_type: DataType) -> ColumnDefStmt {
    ColumnDefStmt {
        name,
        data_type,
        type_name: None,
        primary_key: false,
        not_null: false,
        unique: false,
        default: None,
        check: None,
        generated: None,
        references: None,
    }
}

/// Whether a foreign key of a table other than `table` references `table`.
pub(super) fn is_referenced_by_another_table(schema: &Schema, table: &Table) -> bool {
    schema.tables.iter().any(|other| {
        (other.name != table.name || other.database != table.database)
            && other
                .foreign_keys
                .iter()
                .any(|fk| fk.parent_table == table.name && fk.parent_database == table.database)
    })
}

/// Whether a UNIQUE constraint, an index or a foreign key of `table`, or a
/// foreign key that references `table`, uses `column`.
pub(super) fn is_constrained_column(schema: &Schema, table: &Table, column: &str) -> bool {
    let named = |columns: &[String]| columns.iter().any(|c| c == column);
    let referenced = schema.tables.iter().any(|other| {
        other.foreign_keys.iter().any(|fk| {
            fk.parent_table == table.name
                && fk.parent_database == table.database
                && named(&fk.parent_columns)
        })
    });
    table.columns.iter().any(|c| c.name == column && c.unique)
        || table.unique_keys.iter().any(|key| named(key))
        || table.foreign_keys.iter().any(|fk| named(&fk.columns))
        || schema.indexes.iter().any(|index| {
            index.table_name == table.name
                && index.database == table.database
                && named(&index.columns)
        })
        || referenced
}

/// The table that a CREATE TABLE builds, as far as foreign key generation
/// changes it.
pub(super) struct NewTable<'a> {
    /// The database or schema of the table, with the convention of
    /// `Table::database`.
    pub(super) database: Option<&'a str>,
    pub(super) name: &'a str,
    pub(super) columns: Vec<ColumnDefStmt>,
    pub(super) col_names: HashSet<String>,
    pub(super) constraints: Vec<TableConstraint>,
    /// The deferral mode of the table's first foreign key, which its other
    /// foreign keys follow while the policy avoids
    /// [`KnownGap::FailedStatementKeepsDeferredViolations`] (#13043).
    pub(super) deferral: Option<bool>,
}

impl NewTable<'_> {
    /// Whether `key` is a key of this table.
    pub(super) fn owns(&self, key: &ParentKey) -> bool {
        key.database.as_deref() == self.database && key.table == self.name
    }

    fn table_ref(&self) -> TableRef {
        (self.database.map(str::to_string), self.name.to_string())
    }
}

/// A parent key that a new foreign key can reference.
pub(super) struct ParentKey {
    /// The parent's database or schema, with the convention of
    /// `Table::database`.
    pub(super) database: Option<String>,
    pub(super) table: String,
    /// The key columns with their types, in key order.
    pub(super) columns: TypedKey,
    /// Whether the key is the parent's primary key, so that the reference
    /// may omit the parent column list.
    pub(super) is_primary_key: bool,
}

impl ParentKey {
    /// Whether the key is the rowid of its table: an INTEGER PRIMARY KEY.
    pub(super) fn is_rowid(&self) -> bool {
        self.is_primary_key && matches!(self.columns.as_slice(), [(_, DataType::Integer)])
    }

    fn table_ref(&self) -> TableRef {
        (self.database.clone(), self.table.clone())
    }
}

/// How `declare_foreign_key` declares a foreign key. `None` omits an
/// action, which means NO ACTION.
pub(super) struct FkOptions {
    pub(super) on_delete: Option<FkAction>,
    on_update: Option<FkAction>,
    /// `DEFERRABLE INITIALLY DEFERRED`. Only the SQLite dialect sets it.
    pub(super) deferred: bool,
    /// Give every child column that can have one another type than its
    /// parent column (see `FkShape::CrossType`), instead of drawing the type
    /// with `cross_type_probability`.
    pub(super) cross_type: bool,
}

impl FkOptions {
    /// Actions drawn as `choose_fk_action` draws them for `parent`, no
    /// deferral, and child types drawn as usual.
    pub(super) fn random(
        ctx: &mut Context,
        policy: &Policy,
        schema: &Schema,
        parent: &ParentKey,
    ) -> Self {
        let (earlier_deletes, earlier_updates) = earlier_actions(schema, parent, &[]);
        let config = &policy.foreign_key_config;
        Self {
            on_delete: choose_fk_action(ctx, config, &earlier_deletes),
            on_update: choose_fk_action(ctx, config, &earlier_updates),
            deferred: false,
            cross_type: false,
        }
    }
}

/// Add foreign keys to the table that a CREATE TABLE creates. Each foreign
/// key gets new child columns of the parent key's types, and becomes a
/// column REFERENCES clause or a table FOREIGN KEY constraint.
#[trace_gen(Origin::ForeignKey)]
pub(super) fn generate_foreign_key<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
) {
    let policy = generator.policy();
    let config = &policy.foreign_key_config;
    let count = ctx.gen_range_inclusive(1, config.max_per_table.max(1));
    // The parents of the foreign keys declared so far in this statement, with
    // their ON DELETE and ON UPDATE actions.
    let mut declared: Vec<(Option<String>, String, FkAction, FkAction)> = Vec::new();
    for _ in 0..count {
        let candidates = parent_key_candidates(generator, ctx, table);
        let own = (table.database.map(str::to_string), table.name.to_string());
        let Some(parent) = choose_parent_key(ctx, config, own, candidates, &declared) else {
            break;
        };
        let (earlier_deletes, earlier_updates) =
            earlier_actions(generator.schema(), &parent, &declared);
        let mut options = FkOptions {
            on_delete: choose_fk_action(ctx, config, &earlier_deletes),
            on_update: choose_fk_action(ctx, config, &earlier_updates),
            deferred: match policy.dialect {
                Dialect::Sqlite => ctx.gen_bool_with_prob(config.deferred_probability),
                Dialect::Postgres => false,
            },
            cross_type: false,
        };
        declare_foreign_key(generator, ctx, table, &parent, &mut options);
        declared.push((
            parent.database,
            parent.table,
            options.on_delete.unwrap_or(FkAction::NoAction),
            options.on_update.unwrap_or(FkAction::NoAction),
        ));
    }
}

/// Declare a foreign key of `table` to `parent`: add new child columns for
/// the parent key, and a column REFERENCES clause or a table FOREIGN KEY
/// constraint. To avoid a known gap it may change the actions of
/// `options`, which then hold the declared actions. While the policy avoids
/// [`KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite`],
/// a key to the table's own key, unless that key is the rowid, has child
/// columns of the parent types. While it avoids
/// [`KnownGap::KeyActionMissesCountedChildInSqlite`], a key with a
/// CASCADE or SET NULL action, unless its parent key is the rowid, gives a
/// child column the parent type when only the parent type has a numeric
/// affinity. A key of `FkShape::CrossType` keeps its child types, and its
/// CASCADE and SET NULL actions become NO ACTION instead.
pub(super) fn declare_foreign_key<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &mut NewTable,
    parent: &ParentKey,
    options: &mut FkOptions,
) {
    let policy = generator.policy();
    let config = &policy.foreign_key_config;
    if policy.avoids(KnownGap::ReplaceOrUpsertSkipsCheckInSqlite) {
        keep_set_null_checks(generator.schema(), ctx, table, parent, options);
    }
    let sets_default = options.on_delete == Some(FkAction::SetDefault)
        || options.on_update == Some(FkAction::SetDefault);
    let own_key_gap = KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite;
    let keeps_parent_types = policy.avoids(own_key_gap) && table.owns(parent) && !parent.is_rowid();
    let action_gap = KnownGap::KeyActionMissesCountedChildInSqlite;
    let keeps_numeric_parent_types = policy.avoids(action_gap)
        && !parent.is_rowid()
        && (finds_children_by_old_key(options.on_delete)
            || finds_children_by_old_key(options.on_update));
    let mut drops_old_key_actions = false;
    let mut child_columns = Vec::with_capacity(parent.columns.len());
    for (parent_column, parent_type) in &parent.columns {
        let (data_type, type_name) = if options.cross_type {
            cross_child_type(generator, ctx, table, parent, parent_column, *parent_type)
        } else {
            let data_type = choose_child_type(ctx, config, policy.dialect, *parent_type);
            // PostgreSQL reads REAL as float4, so a child column needs a
            // PostgreSQL type name of its family, such as double precision.
            let type_name = match policy.dialect {
                Dialect::Sqlite => None,
                Dialect::Postgres => {
                    let drawn = choose_pg_type_name(ctx, data_type, policy);
                    let parent_type_name =
                        parent_type_name(ctx, policy, parent, parent_column, table);

                    foreign_key_child_type_name(ctx, policy, data_type, drawn, parent_type_name)
                }
            };
            (data_type, type_name)
        };
        let data_type = if keeps_parent_types && data_type != *parent_type {
            ctx.record_avoided_gap(own_key_gap);
            *parent_type
        } else if keeps_numeric_parent_types
            && has_numeric_affinity(*parent_type)
            && !has_numeric_affinity(data_type)
        {
            ctx.record_avoided_gap(action_gap);
            if options.cross_type {
                drops_old_key_actions = true;
                data_type
            } else {
                *parent_type
            }
        } else {
            data_type
        };
        let name = ctx.gen_unique_name("col", &table.col_names);
        table.col_names.insert(name.clone());
        let default = if sets_default {
            let lit = generate_set_default_value(
                ctx,
                policy,
                &table_literal_key(policy, parent.database.as_deref(), &parent.table),
                parent_column,
                data_type,
            );
            Some(Expr::literal(ctx, lit))
        } else {
            None
        };
        table.columns.push(ColumnDefStmt {
            name: name.clone(),
            data_type,
            type_name,
            primary_key: false,
            not_null: false,
            unique: false,
            default,
            check: None,
            generated: None,
            references: None,
        });
        child_columns.push(name);
    }
    if drops_old_key_actions {
        for action in [&mut options.on_delete, &mut options.on_update] {
            if finds_children_by_old_key(*action) {
                *action = Some(FkAction::NoAction);
            }
        }
    }

    let parent_columns = if parent.is_primary_key
        && ctx.gen_bool_with_prob(config.omit_parent_columns_probability)
    {
        Vec::new()
    } else {
        parent
            .columns
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    };
    let deferred = choose_deferral(ctx, policy, &mut table.deferral, options.deferred);
    let as_column =
        child_columns.len() == 1 && ctx.gen_bool_with_prob(config.column_constraint_probability);
    let per_row_gap = KnownGap::TursopgRunsKeyActionsPerRow;
    if policy.avoids(per_row_gap) && table.owns(parent) && changes_children(options.on_update) {
        options.on_update = Some(FkAction::NoAction);
        ctx.record_avoided_gap(per_row_gap);
    }
    if policy.avoids(KnownGap::TursopgChecksRestrictFirst) {
        keep_restrict_apart_from_actions(generator.schema(), ctx, table, parent, options);
    }
    if policy.avoids(KnownGap::TursopgChecksNoActionAtStatementEnd) {
        keep_no_action_apart_from_cascades(generator.schema(), ctx, table, parent, options);
    }
    let references = ForeignKeyClause {
        parent_schema: match policy.dialect {
            Dialect::Sqlite => None,
            Dialect::Postgres => parent.database.clone(),
        },
        parent_table: parent.table.clone(),
        parent_columns,
        on_delete: options.on_delete,
        on_update: options.on_update,
        deferred,
    };
    match table.columns.last_mut() {
        Some(column) if as_column => column.references = Some(references),
        Some(_) | None => table.constraints.push(TableConstraint::ForeignKey {
            columns: child_columns,
            references,
        }),
    }
}

/// Keep a new foreign key of `table` to `parent` out of
/// [`KnownGap::TursopgChecksRestrictFirst`]. PostgreSQL first changes all
/// rows of a statement, and then runs the RI triggers of the rows in the
/// order in which the statement's plan visits the rows. So the result of a
/// RESTRICT key depends on the actions of every key of the same child and
/// parent tables for the same event, in both orders of declaration, and on
/// the CASCADE keys that a DELETE runs before it. One key of each such pair
/// gets NO ACTION: a new RESTRICT key when a key of the same parent table
/// has an action for its event, when it references its own table, or when
/// one DELETE can delete rows of the parent and, through CASCADE keys, rows
/// of the new table; and a new key with an action when a key of the same
/// parent table is RESTRICT for that event, or when its ON DELETE CASCADE
/// would make such a DELETE for a RESTRICT key.
fn keep_restrict_apart_from_actions(
    schema: &Schema,
    ctx: &mut Context,
    table: &NewTable,
    parent: &ParentKey,
    options: &mut FkOptions,
) {
    let gap = KnownGap::TursopgChecksRestrictFirst;
    let keys = declared_keys(table);
    let parent_table = parent.table_ref();
    let self_reference = table.owns(parent);
    let same_parent: Vec<[Option<FkAction>; 2]> = keys
        .iter()
        .filter(|key| key.parent == parent_table)
        .map(|key| key.actions)
        .collect();
    for (event, action) in [&mut options.on_delete, &mut options.on_update]
        .into_iter()
        .enumerate()
    {
        let conflicts = if *action == Some(FkAction::Restrict) {
            self_reference
                || same_parent.iter().any(|old| changes_children(old[event]))
                || (event == ON_DELETE && delete_reaches_both(schema, table, &keys, &parent_table))
        } else if changes_children(*action) {
            same_parent
                .iter()
                .any(|old| old[event] == Some(FkAction::Restrict))
                || (*action == Some(FkAction::Cascade)
                    && event == ON_DELETE
                    && new_cascade_reaches_checked_key(schema, table, &keys, &parent_table, |a| {
                        a == Some(FkAction::Restrict)
                    }))
        } else {
            false
        };
        if conflicts {
            *action = Some(FkAction::NoAction);
            ctx.record_avoided_gap(gap);
        }
    }
}

/// Keep a new foreign key of `table` to `parent` out of
/// [`KnownGap::TursopgChecksNoActionAtStatementEnd`]. PostgreSQL checks an
/// ON DELETE NO ACTION or SET DEFAULT key when its RI trigger runs, which
/// can be before a CASCADE deletes the child row. The new key gets ON
/// DELETE SET NULL, which does not check, when it is such a key to a table
/// whose DELETE can also delete rows of the new table through CASCADE keys,
/// or when its ON DELETE CASCADE would make such a DELETE for a key of the
/// new table that checks.
fn keep_no_action_apart_from_cascades(
    schema: &Schema,
    ctx: &mut Context,
    table: &NewTable,
    parent: &ParentKey,
    options: &mut FkOptions,
) {
    let keys = declared_keys(table);
    let parent_table = parent.table_ref();
    let conflicts = if checks_on_delete(options.on_delete) {
        delete_reaches_both(schema, table, &keys, &parent_table)
    } else if options.on_delete == Some(FkAction::Cascade) {
        new_cascade_reaches_checked_key(schema, table, &keys, &parent_table, checks_on_delete)
    } else {
        false
    };
    if conflicts {
        options.on_delete = Some(FkAction::SetNull);
        ctx.record_avoided_gap(KnownGap::TursopgChecksNoActionAtStatementEnd);
    }
}

/// Whether an ON DELETE action checks, when its RI trigger runs, that no
/// child row references the deleted parent row: NO ACTION, also when the
/// clause is left out, and SET DEFAULT after it writes the default.
fn checks_on_delete(action: Option<FkAction>) -> bool {
    match action {
        None | Some(FkAction::NoAction | FkAction::SetDefault) => true,
        Some(FkAction::Cascade | FkAction::SetNull | FkAction::Restrict) => false,
    }
}

/// The index of the ON DELETE action in [`DeclaredKey::actions`].
const ON_DELETE: usize = 0;

/// Whether a new ON DELETE CASCADE key of `table` to `parent` makes one
/// DELETE reach both rows of `table` and the parent rows of a key of
/// `keys`, the keys that `table` declares so far, whose ON DELETE action
/// `checks` accepts (see [`delete_reaches_both`]).
fn new_cascade_reaches_checked_key(
    schema: &Schema,
    table: &NewTable,
    keys: &[DeclaredKey],
    parent: &TableRef,
    checks: impl Fn(Option<FkAction>) -> bool,
) -> bool {
    let mut with_new = keys.to_vec();
    with_new.push(DeclaredKey {
        parent: parent.clone(),
        actions: [Some(FkAction::Cascade), None],
    });
    keys.iter().any(|key| {
        checks(key.actions[ON_DELETE]) && delete_reaches_both(schema, table, &with_new, &key.parent)
    })
}

/// Whether one DELETE can delete rows of `parent` and, through ON DELETE
/// CASCADE keys, rows of the new table `table`, whose keys are `keys`. That
/// is so when a table is a cascade ancestor of both `parent` and a parent
/// of a CASCADE key of `table`. PostgreSQL runs the triggers of the rows
/// that a cascade deletes after the triggers of the rows that the statement
/// deletes, so it checks a key of `table` to `parent` before such a
/// cascade, where Turso runs the cascade first.
fn delete_reaches_both(
    schema: &Schema,
    table: &NewTable,
    keys: &[DeclaredKey],
    parent: &TableRef,
) -> bool {
    let parent_ancestors = cascade_ancestors(schema, table, keys, parent);
    cascade_parents(schema, table, keys, &table.table_ref())
        .iter()
        .any(|cascade_parent| {
            !cascade_ancestors(schema, table, keys, cascade_parent).is_disjoint(&parent_ancestors)
        })
}

/// The tables whose DELETE can delete rows of `start`: `start`, the parents
/// of its ON DELETE CASCADE keys, their parents, and so on. The keys of the
/// new table `table` are `keys`.
fn cascade_ancestors(
    schema: &Schema,
    table: &NewTable,
    keys: &[DeclaredKey],
    start: &TableRef,
) -> HashSet<TableRef> {
    let mut ancestors = HashSet::from([start.clone()]);
    let mut pending = vec![start.clone()];
    while let Some(child) = pending.pop() {
        for parent in cascade_parents(schema, table, keys, &child) {
            if ancestors.insert(parent.clone()) {
                pending.push(parent);
            }
        }
    }
    ancestors
}

/// The parents of the ON DELETE CASCADE keys of `child`. The keys of the
/// new table `table` are `keys`.
fn cascade_parents(
    schema: &Schema,
    table: &NewTable,
    keys: &[DeclaredKey],
    child: &TableRef,
) -> Vec<TableRef> {
    if *child == table.table_ref() {
        return keys
            .iter()
            .filter(|key| key.actions[ON_DELETE] == Some(FkAction::Cascade))
            .map(|key| key.parent.clone())
            .collect();
    }
    schema
        .tables
        .iter()
        .filter(|t| t.database == child.0 && t.name == child.1)
        .flat_map(|t| &t.foreign_keys)
        .filter(|fk| fk.on_delete == FkAction::Cascade)
        .map(|fk| (fk.parent_database.clone(), fk.parent_table.clone()))
        .collect()
}

/// Keep a new foreign key of `table` to `parent` out of
/// [`KnownGap::ReplaceOrUpsertSkipsCheckInSqlite`]. No trigger body may
/// change the rows of the parent table of a SET NULL key (see
/// `trigger_write_hides_set_null_check`), and the key must not make it so.
/// A SET NULL action of the new key becomes NO ACTION when a trigger body
/// can change `parent`. Another action that changes child rows becomes NO
/// ACTION when a trigger body can change `parent` and so would change
/// `table`, while `table` has a SET NULL key to itself or another table
/// references a table of its name.
fn keep_set_null_checks(
    schema: &Schema,
    ctx: &mut Context,
    table: &NewTable,
    parent: &ParentKey,
    options: &mut FkOptions,
) {
    let gap = KnownGap::ReplaceOrUpsertSkipsCheckInSqlite;
    let changed = changed_by_triggers(schema);
    let is_changed = |database: Option<&str>, name: &str| {
        changed
            .iter()
            .any(|t| t.database.as_deref() == database && t.name == name)
    };
    let mut table_changed = is_trigger_write_target(schema, table.name);
    let mut sets_null_on_itself = false;
    for key in declared_keys(table) {
        let (_, parent_table) = &key.parent;
        if parent_table == table.name {
            sets_null_on_itself |= key.actions.contains(&Some(FkAction::SetNull));
        } else if key.actions.into_iter().any(changes_children)
            && is_changed(table.database, parent_table)
        {
            table_changed = true;
        }
    }
    let parent_changed = if table.owns(parent) {
        table_changed
    } else {
        is_changed(parent.database.as_deref(), &parent.table)
    };
    if !parent_changed {
        return;
    }
    let referenced = schema
        .tables
        .iter()
        .flat_map(|t| &t.foreign_keys)
        .any(|fk| fk.parent_table == table.name && fk.parent_database.as_deref() == table.database);
    let key_adds_changed_table =
        !table.owns(parent) && !table_changed && (sets_null_on_itself || referenced);
    for action in [&mut options.on_delete, &mut options.on_update] {
        if *action == Some(FkAction::SetNull)
            || (key_adds_changed_table && changes_children(*action))
        {
            *action = Some(FkAction::NoAction);
            ctx.record_avoided_gap(gap);
        }
    }
}

/// A table, as its database or schema (with the convention of
/// `Table::database`) and its name.
type TableRef = (Option<String>, String);

/// A foreign key that a new table declares.
#[derive(Clone)]
struct DeclaredKey {
    parent: TableRef,
    /// The ON DELETE and ON UPDATE actions. `None` means NO ACTION.
    actions: [Option<FkAction>; 2],
}

/// The foreign keys that `table` declares so far.
fn declared_keys(table: &NewTable) -> Vec<DeclaredKey> {
    let column_keys = table
        .columns
        .iter()
        .filter_map(|column| column.references.as_ref());
    let constraint_keys = table
        .constraints
        .iter()
        .filter_map(|constraint| match constraint {
            TableConstraint::ForeignKey { references, .. } => Some(references),
            TableConstraint::PrimaryKey(_) | TableConstraint::Unique(_) => None,
        });
    column_keys
        .chain(constraint_keys)
        .map(|clause| DeclaredKey {
            parent: (clause.parent_schema.clone(), clause.parent_table.clone()),
            actions: [clause.on_delete, clause.on_update],
        })
        .collect()
}

/// Whether a foreign key action changes or deletes the child rows.
fn changes_children(action: Option<FkAction>) -> bool {
    match action {
        Some(FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault) => true,
        Some(FkAction::NoAction | FkAction::Restrict) | None => false,
    }
}

/// Whether SQLite opens no statement journal for a foreign key action and
/// finds the child rows of the action by the old parent key (see
/// [`KnownGap::KeyActionMissesCountedChildInSqlite`]): CASCADE and
/// SET NULL. SET DEFAULT counts as a check that can end the statement.
fn finds_children_by_old_key(action: Option<FkAction>) -> bool {
    match action {
        Some(FkAction::Cascade | FkAction::SetNull) => true,
        Some(FkAction::SetDefault | FkAction::NoAction | FkAction::Restrict) | None => false,
    }
}

/// Whether SQLite gives a column declared with the type name of `data_type`
/// a numeric affinity (INTEGER, REAL or NUMERIC), by its rules for type
/// names: a name with INT, REAL, FLOA or DOUB, or one with no CHAR, CLOB,
/// TEXT or BLOB, such as NULL or BOOLEAN. A column with no type name has no
/// affinity.
fn has_numeric_affinity(data_type: DataType) -> bool {
    match data_type {
        DataType::Integer
        | DataType::Real
        | DataType::Numeric
        | DataType::Null
        | DataType::Boolean => true,
        DataType::Text | DataType::Blob | DataType::Any => false,
    }
}

/// The deferral mode of the next foreign key of a table, `drawn` unless the
/// policy avoids [`KnownGap::FailedStatementKeepsDeferredViolations`]
/// (#13043). That bug needs a statement on a table with both a deferred and
/// an immediate foreign key, so then every foreign key takes the mode of the
/// table's first one, `first`.
fn choose_deferral(
    ctx: &mut Context,
    policy: &Policy,
    first: &mut Option<bool>,
    drawn: bool,
) -> bool {
    if !policy.avoids(KnownGap::FailedStatementKeepsDeferredViolations) {
        return drawn;
    }
    let mode = *first.get_or_insert(drawn);
    if mode != drawn {
        ctx.record_avoided_gap(KnownGap::FailedStatementKeepsDeferredViolations);
    }
    mode
}

/// The declared type name of `column` of the parent key `parent`, as one of
/// the names that the dialect writes.
fn parent_type_name(
    ctx: &Context,
    policy: &Policy,
    parent: &ParentKey,
    column: &str,
    table: &NewTable,
) -> Option<&'static str> {
    if table.owns(parent) {
        return table
            .columns
            .iter()
            .find(|c| c.name == column)
            .and_then(|c| c.type_name);
    }

    let parent_table = table_literal_key(policy, parent.database.as_deref(), &parent.table);

    ctx.column_type_name(&parent_table, column)
        .and_then(known_pg_type_name)
}

/// Every key that a new foreign key of `table` can reference: the keys of
/// the existing tables the dialect allows as parents, and the keys of the
/// new table itself. While the policy avoids
/// [`KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite`], a key
/// that lists a column twice, or that a unique index listing a column
/// twice matches, is not a parent key.
pub(super) fn parent_key_candidates<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &NewTable,
) -> Vec<ParentKey> {
    let schema = generator.schema();
    let policy = generator.policy();
    let target_db = table.database;
    let repeated_column_gap = KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite;
    let mut candidates = Vec::new();
    for parent in &schema.tables {
        // SQLite looks the parent up in the child's database. PostgreSQL
        // allows any schema, but a temporary table and a permanent table
        // cannot reference each other.
        let allowed = match policy.dialect {
            Dialect::Sqlite => parent.database.as_deref() == target_db,
            Dialect::Postgres => {
                (parent.database.as_deref() == Some("temp")) == (target_db == Some("temp"))
            }
        };
        if !allowed {
            continue;
        }
        let primary_key = parent.primary_key_columns();
        let keys = schema.candidate_keys(parent);
        for key in &keys {
            // The index can exist before any foreign key references the
            // table, so CREATE INDEX could not make it non-unique.
            if policy.avoids(repeated_column_gap)
                && keys.iter().any(|index| repeated_index_matches(index, key))
            {
                ctx.record_avoided_gap(repeated_column_gap);
                continue;
            }
            let typed: Option<TypedKey> = key
                .iter()
                .map(|name| {
                    parent
                        .columns
                        .iter()
                        .find(|c| &c.name == name)
                        .map(|c| (name.clone(), c.data_type))
                })
                .collect();
            if let Some(typed) = typed {
                candidates.push(ParentKey {
                    database: parent.database.clone(),
                    table: parent.name.clone(),
                    columns: typed,
                    is_primary_key: *key == primary_key,
                });
            }
        }
    }

    let typed_column = |name: &String| {
        table
            .columns
            .iter()
            .find(|c| &c.name == name && c.generated.is_none())
            .map(|c| (name.clone(), c.data_type))
    };
    let mut own_keys: Vec<(Vec<String>, bool)> = table
        .columns
        .iter()
        .filter(|c| (c.primary_key || c.unique) && c.generated.is_none())
        .map(|c| (vec![c.name.clone()], c.primary_key))
        .collect();
    for constraint in &table.constraints {
        match constraint {
            TableConstraint::PrimaryKey(key) => own_keys.push((key.clone(), true)),
            TableConstraint::Unique(key) => own_keys.push((key.clone(), false)),
            TableConstraint::ForeignKey { .. } => {}
        }
    }
    for (key, is_primary_key) in own_keys {
        let typed: Option<TypedKey> = key.iter().map(typed_column).collect();
        if let Some(typed) = typed {
            candidates.push(ParentKey {
                database: target_db.map(str::to_string),
                table: table.name.to_string(),
                columns: typed,
                is_primary_key,
            });
        }
    }
    candidates
}

/// Pick the parent key of the next foreign key of the new table `own`. The
/// new table itself is the parent with `self_reference_probability`. With
/// `restrict_cascade_pair_probability` the parent of an earlier foreign key
/// of this statement is used again, so that one parent gets both RESTRICT
/// and CASCADE children. A composite key is preferred with
/// `composite_key_probability`.
fn choose_parent_key(
    ctx: &mut Context,
    config: &ForeignKeyConfig,
    own: (Option<String>, String),
    candidates: Vec<ParentKey>,
    declared: &[(Option<String>, String, FkAction, FkAction)],
) -> Option<ParentKey> {
    let is_own = |key: &ParentKey| key.database == own.0 && key.table == own.1;
    let has_own = candidates.iter().any(is_own);
    let has_other = candidates.iter().any(|k| !is_own(k));
    let paired = declared
        .iter()
        .find(|(database, table, ..)| {
            candidates
                .iter()
                .any(|k| &k.database == database && &k.table == table)
        })
        .map(|(database, table, ..)| (database.clone(), table.clone()));

    let parent = if let Some(paired) =
        paired.filter(|_| ctx.gen_bool_with_prob(config.restrict_cascade_pair_probability))
    {
        paired
    } else if has_own && (!has_other || ctx.gen_bool_with_prob(config.self_reference_probability)) {
        own.clone()
    } else {
        let others: Vec<(Option<String>, String)> = candidates
            .iter()
            .filter(|k| !is_own(k))
            .map(|k| (k.database.clone(), k.table.clone()))
            .collect();
        ctx.choose(&others)?.clone()
    };

    let mut keys: Vec<ParentKey> = candidates
        .into_iter()
        .filter(|k| k.database == parent.0 && k.table == parent.1)
        .collect();
    let has_composite = keys.iter().any(|k| k.columns.len() > 1);
    let has_single = keys.iter().any(|k| k.columns.len() == 1);
    if has_composite && has_single {
        let composite = ctx.gen_bool_with_prob(config.composite_key_probability);
        keys.retain(|k| (k.columns.len() > 1) == composite);
    }
    let index = ctx.gen_range(keys.len());
    (index < keys.len()).then(|| keys.swap_remove(index))
}

/// The ON DELETE and ON UPDATE actions of the existing foreign keys and of
/// the foreign keys declared so far in this statement that reference the
/// table of `parent`.
fn earlier_actions(
    schema: &Schema,
    parent: &ParentKey,
    declared: &[(Option<String>, String, FkAction, FkAction)],
) -> (Vec<FkAction>, Vec<FkAction>) {
    let existing = schema
        .tables
        .iter()
        .flat_map(|t| &t.foreign_keys)
        .filter(|fk: &&ForeignKey| {
            fk.parent_table == parent.table && fk.parent_database == parent.database
        })
        .map(|fk| (fk.on_delete, fk.on_update));
    let in_statement = declared
        .iter()
        .filter(|(database, table, ..)| *database == parent.database && *table == parent.table)
        .map(|(_, _, on_delete, on_update)| (*on_delete, *on_update));
    existing.chain(in_statement).unzip()
}

/// Pick an action of a foreign key, or `None` to omit it. When the parent
/// already has a CASCADE child but no RESTRICT child, or the reverse, the
/// missing one is picked with `restrict_cascade_pair_probability`.
fn choose_fk_action(
    ctx: &mut Context,
    config: &ForeignKeyConfig,
    earlier: &[FkAction],
) -> Option<FkAction> {
    let has_cascade = earlier.contains(&FkAction::Cascade);
    let has_restrict = earlier.contains(&FkAction::Restrict);
    if has_cascade != has_restrict
        && ctx.gen_bool_with_prob(config.restrict_cascade_pair_probability)
    {
        return Some(if has_cascade {
            FkAction::Restrict
        } else {
            FkAction::Cascade
        });
    }
    if ctx.gen_bool_with_prob(config.omit_action_probability) {
        return None;
    }
    let weights = &config.action_weights;
    let items = [
        (FkAction::NoAction, weights.no_action),
        (FkAction::Restrict, weights.restrict),
        (FkAction::SetNull, weights.set_null),
        (FkAction::SetDefault, weights.set_default),
        (FkAction::Cascade, weights.cascade),
    ];
    let index = ctx.weighted_index(&items.map(|(_, w)| w))?;
    Some(items[index].0)
}

/// The type of a child column whose parent column has type `parent_type`.
/// In PostgreSQL the child keeps the type family of its parent. SQLite
/// compares the values after applying the parent's affinity, so with
/// `cross_type_probability` a TEXT or REAL child references an INTEGER
/// parent, or an INTEGER child a TEXT or REAL parent.
fn choose_child_type(
    ctx: &mut Context,
    config: &ForeignKeyConfig,
    dialect: Dialect,
    parent_type: DataType,
) -> DataType {
    match dialect {
        Dialect::Postgres => parent_type,
        Dialect::Sqlite => {
            if !ctx.gen_bool_with_prob(config.cross_type_probability) {
                return parent_type;
            }
            sqlite_cross_type(ctx, parent_type)
        }
    }
}

/// Another SQLite type than `parent_type` for a child column, when the
/// child value then still can equal the parent value after the parent's
/// affinity converts it: TEXT or REAL for INTEGER, INTEGER for TEXT or REAL.
/// Other types stay as they are.
fn sqlite_cross_type(ctx: &mut Context, parent_type: DataType) -> DataType {
    match parent_type {
        DataType::Integer => *ctx
            .choose(&[DataType::Text, DataType::Real])
            .unwrap_or(&DataType::Text),
        DataType::Text | DataType::Real => DataType::Integer,
        DataType::Blob | DataType::Null | DataType::Numeric | DataType::Any | DataType::Boolean => {
            parent_type
        }
    }
}

/// Whether a child column can have another type than a parent column of
/// type `parent_type`, in the sense of `FkShape::CrossType`.
pub(super) fn can_cross_type(dialect: Dialect, parent_type: DataType) -> bool {
    match dialect {
        Dialect::Sqlite => matches!(
            parent_type,
            DataType::Integer | DataType::Text | DataType::Real
        ),
        Dialect::Postgres => !pg_limited_type_names(parent_type).is_empty(),
    }
}

/// The type, and in PostgreSQL the type name, of a child column whose type
/// differs from its parent column `parent_column` of `parent`, when that
/// column's type allows it (`can_cross_type`). In PostgreSQL the family
/// stays and the declared type changes, such as bigint for smallint; the
/// choice then goes through `foreign_key_child_type_name`, which applies
/// the known gaps of child types.
fn cross_child_type<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &NewTable,
    parent: &ParentKey,
    parent_column: &str,
    parent_type: DataType,
) -> (DataType, Option<&'static str>) {
    let policy = generator.policy();
    match policy.dialect {
        Dialect::Sqlite => (sqlite_cross_type(ctx, parent_type), None),
        Dialect::Postgres => {
            let parent_declared =
                parent_declared_type(generator.schema(), table, parent, parent_column);
            let parent_name = parent_type_name(ctx, policy, parent, parent_column, table);
            let others: Vec<&'static str> = pg_type_names(parent_type)
                .filter(|name| Some(pg_format_type(name)) != parent_declared)
                .filter(|name| child_type_holds_parent(policy, Some(name), parent_name))
                .collect();
            let drawn = match ctx.choose(&others) {
                Some(name) => Some(*name),
                None => choose_pg_type_name(ctx, parent_type, policy),
            };
            let type_name =
                foreign_key_child_type_name(ctx, policy, parent_type, drawn, parent_name);

            (parent_type, type_name)
        }
    }
}

/// The PostgreSQL type of `column` of `parent` as `format_type` prints it.
fn parent_declared_type(
    schema: &Schema,
    table: &NewTable,
    parent: &ParentKey,
    column: &str,
) -> Option<String> {
    if table.owns(parent) {
        return table
            .columns
            .iter()
            .find(|c| c.name == column)
            .and_then(|c| c.type_name)
            .map(pg_format_type);
    }
    schema
        .table_in_database(&parent.table, parent.database.as_deref())?
        .columns
        .iter()
        .find(|c| c.name == column)?
        .declared_type
        .clone()
}

/// The DEFAULT of a SET DEFAULT child column: often a value that the parent
/// key holds, so that the action leaves a valid reference, otherwise a key
/// value that may be missing from the parent. `parent_key` is the parent's
/// stored literal key (`table_literal_key`).
fn generate_set_default_value(
    ctx: &mut Context,
    policy: &Policy,
    parent_key: &str,
    parent_column: &str,
    data_type: DataType,
) -> Literal {
    let config = &policy.foreign_key_config;
    if ctx.gen_bool_with_prob(config.set_default_parent_value_probability) {
        if let Some(lit) = ctx.choose_stored_literal(parent_key, parent_column) {
            return lit;
        }
    }
    generate_key_literal(ctx, data_type, policy)
}

/// The literal that an INSERT, UPDATE or upsert writes to `column` of
/// `table`. A child column of a foreign key often gets a value its parent key
/// is known to hold, sometimes NULL. A key column often gets a value from the
/// small key range, so that keys collide. A key value is sometimes written in
/// another form of the same number (`in_number_like_form`). Without foreign
/// key settings this is `generate_plain_value`, and it uses the RNG in the
/// same way.
pub(super) fn generate_column_value<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    column: &ColumnDef,
) -> Literal {
    let policy = generator.policy();
    let config = &policy.foreign_key_config;
    if config.key_value_probability <= 0.0
        && config.parent_value_probability <= 0.0
        && config.null_value_probability <= 0.0
    {
        return generate_plain_value(ctx, policy, table, column);
    }
    let schema = generator.schema();
    if let Some((fk, position)) = table.foreign_key_of_column(&column.name) {
        if ctx.gen_bool_with_prob(config.null_value_probability) {
            return Literal::Null;
        }
        if ctx.gen_bool_with_prob(config.parent_value_probability) {
            let parent_key =
                table_literal_key(policy, fk.parent_database.as_deref(), &fk.parent_table);
            let parent_value = schema
                .referenced_columns(fk)
                .and_then(|columns| columns.get(position).cloned())
                .and_then(|parent_column| ctx.choose_stored_literal(&parent_key, &parent_column));
            if let Some(lit) = parent_value {
                return in_number_like_form(ctx, policy, column.data_type, lit);
            }
        }
    } else if !is_key_column(schema, table, &column.name) {
        return generate_plain_value(ctx, policy, table, column);
    }
    let lit = if ctx.gen_bool_with_prob(config.key_value_probability) {
        generate_key_literal(ctx, column.data_type, policy)
    } else {
        generate_plain_value(ctx, policy, table, column)
    };
    in_number_like_form(ctx, policy, column.data_type, lit)
}

/// A random literal for `column` of `table` in the policy's dialect. In
/// PostgreSQL it fits the column's declared type, such as the range of a
/// smallint or the length of a varchar.
pub(super) fn generate_plain_value(
    ctx: &mut Context,
    policy: &Policy,
    table: &Table,
    column: &ColumnDef,
) -> Literal {
    match policy.dialect {
        Dialect::Sqlite => generate_literal(ctx, column.data_type, policy),
        Dialect::Postgres => generate_column_pg_literal(
            ctx,
            policy,
            &stored_literal_table_key(policy, table),
            column,
        ),
    }
}

/// Whether a write gives a column whose type SQLite checks for each row
/// (see [`has_checked_type`]) only a literal that the column accepts, to
/// avoid [`KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite`]: in the
/// body of a trigger, which can run in a transaction after the statement
/// wrote the row that fired it, and in every write while a transaction is
/// open. Even a write of one row can change rows before its type check:
/// REPLACE deletes the conflicting row first, and a BEFORE trigger runs
/// before a DO UPDATE.
pub(super) fn keeps_checked_types(ctx: &Context, policy: &Policy) -> bool {
    policy.avoids(KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite)
        && (ctx.writes_trigger_body() || ctx.transaction().is_open())
}

/// Whether SQLite checks the type of each value that a write gives
/// `column` of `table`: a column of a STRICT table that is not ANY, or an
/// INTEGER PRIMARY KEY.
pub(super) fn has_checked_type(table: &Table, column: &ColumnDef) -> bool {
    checked_type(table, column).is_some()
}

/// Whether `value`, written to `column` of `table`, always passes the type
/// check of the column (see [`has_checked_type`]). An expression other than a
/// literal can have any type.
pub(super) fn passes_type_check(table: &Table, column: &ColumnDef, value: &Expr) -> bool {
    match (checked_type(table, column), value) {
        (None, _) => true,
        (Some(data_type), Expr::Literal(lit)) => accepts(data_type, lit),
        (Some(_), _) => false,
    }
}

/// `lit`, or a key literal in its place when the write keeps checked types
/// (see [`keeps_checked_types`]) and `column` of `table` has a checked type
/// (see [`has_checked_type`]) that does not accept `lit`.
pub(super) fn with_checked_type(
    ctx: &mut Context,
    policy: &Policy,
    table: &Table,
    column: &ColumnDef,
    lit: Literal,
) -> Literal {
    if !keeps_checked_types(ctx, policy) {
        return lit;
    }
    match checked_type(table, column) {
        Some(data_type) if !accepts(data_type, &lit) => {
            ctx.record_avoided_gap(KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite);
            generate_key_literal(ctx, data_type, policy)
        }
        Some(_) | None => lit,
    }
}

/// Whether a value of `source_column` of `source`, copied to
/// `target_column` of `target`, always passes the type check of the target
/// column (see [`has_checked_type`]).
pub(super) fn copy_passes_type_check(
    target: &Table,
    target_column: &ColumnDef,
    source: &Table,
    source_column: &str,
) -> bool {
    let source_type = source
        .columns
        .iter()
        .find(|c| c.name == source_column)
        .and_then(|c| checked_type(source, c));
    checked_type(target, target_column)
        .is_none_or(|target_type| accepts_every_value(target_type, source_type))
}

/// Keep the new STRICT table `name` in `database`, with `columns` and
/// `constraints`, out of
/// [`KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite`]. An ON DELETE
/// SET DEFAULT action, or the INSERT of a trigger body, writes a DEFAULT
/// after the statement wrote another row, so a DEFAULT of a column with a
/// checked type becomes a literal that the column accepts. An ON UPDATE
/// CASCADE action writes the new parent key after the statement wrote the
/// parent row, so a deferred key becomes ON UPDATE NO ACTION when a child
/// column has a checked type that does not accept every value of its parent
/// column. The check of an immediate key counts as one that ends the
/// statement with ABORT, so that key keeps its action.
pub(super) fn keep_strict_table_types(
    schema: &Schema,
    ctx: &mut Context,
    policy: &Policy,
    database: Option<&str>,
    name: &str,
    columns: &mut [ColumnDefStmt],
    constraints: &mut [TableConstraint],
) {
    let gap = KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite;
    let mut primary_key = columns.iter().filter(|c| c.primary_key);
    let rowid = match (primary_key.next(), primary_key.next()) {
        (Some(column), None) if column.data_type == DataType::Integer => Some(column.name.clone()),
        _ => None,
    };
    let own: Vec<(String, Option<DataType>)> = columns
        .iter()
        .map(|c| {
            let is_rowid = rowid.as_ref() == Some(&c.name);
            (c.name.clone(), checked_type_of(true, is_rowid, c.data_type))
        })
        .collect();
    let own_type = |column: &str| own.iter().find(|(c, _)| c == column).and_then(|(_, t)| *t);

    for (column, (_, checked)) in columns.iter_mut().zip(&own) {
        let Some(data_type) = *checked else {
            continue;
        };
        let fits = match &column.default {
            None => true,
            Some(Expr::Literal(lit)) => accepts(data_type, lit),
            Some(_) => false,
        };
        if !fits {
            ctx.record_avoided_gap(gap);
            let lit = generate_key_literal(ctx, data_type, policy);
            column.default = Some(Expr::literal(ctx, lit));
        }
    }

    // The parent column at `position` of `clause`. A clause without parent
    // columns references the primary key, which is checked when it is the
    // rowid.
    let parent_type = |clause: &ForeignKeyClause, position: usize| {
        let parent_column = clause.parent_columns.get(position);
        if clause.parent_table == name {
            return match parent_column {
                Some(column) => own_type(column),
                None => rowid.as_ref().map(|_| DataType::Integer),
            };
        }
        let parent = schema.table_in_database(&clause.parent_table, database)?;
        match parent_column {
            Some(column) => parent
                .columns
                .iter()
                .find(|c| &c.name == column)
                .and_then(|c| checked_type(parent, c)),
            None => parent.rowid_alias().map(|_| DataType::Integer),
        }
    };
    let mut keep_cascade = |clause: &mut ForeignKeyClause, child_columns: &[String]| {
        if clause.on_update != Some(FkAction::Cascade) || !clause.deferred {
            return;
        }
        let fits = child_columns.iter().enumerate().all(|(position, column)| {
            own_type(column).is_none_or(|child_type| {
                accepts_every_value(child_type, parent_type(clause, position))
            })
        });
        if !fits {
            clause.on_update = Some(FkAction::NoAction);
            ctx.record_avoided_gap(gap);
        }
    };
    for column in columns.iter_mut() {
        if let Some(clause) = &mut column.references {
            keep_cascade(clause, std::slice::from_ref(&column.name));
        }
    }
    for constraint in constraints.iter_mut() {
        if let TableConstraint::ForeignKey {
            columns,
            references,
        } = constraint
        {
            keep_cascade(references, columns);
        }
    }
}

/// The type that SQLite checks for each value written to `column` of
/// `table`, if it checks one.
fn checked_type(table: &Table, column: &ColumnDef) -> Option<DataType> {
    let is_rowid = table.rowid_alias().is_some_and(|c| c.name == column.name);
    checked_type_of(table.strict, is_rowid, column.data_type)
}

/// The type that SQLite checks for each value written to a column of type
/// `data_type`: INTEGER for the rowid, and the column type in a STRICT
/// table, unless the column is ANY.
fn checked_type_of(strict: bool, is_rowid: bool, data_type: DataType) -> Option<DataType> {
    if is_rowid {
        return Some(DataType::Integer);
    }
    match data_type {
        DataType::Integer | DataType::Real | DataType::Text | DataType::Blob => {
            strict.then_some(data_type)
        }
        // A STRICT table cannot declare these types, except ANY, which has
        // no type check.
        DataType::Null | DataType::Numeric | DataType::Any | DataType::Boolean => None,
    }
}

/// Whether a column that checks `target` accepts every value of a column
/// that checks `source`, or of an unchecked column when `source` is `None`.
fn accepts_every_value(target: DataType, source: Option<DataType>) -> bool {
    matches!(
        (target, source),
        (DataType::Integer, Some(DataType::Integer))
            | (DataType::Real, Some(DataType::Integer | DataType::Real))
            | (
                DataType::Text,
                Some(DataType::Integer | DataType::Real | DataType::Text)
            )
            | (DataType::Blob, Some(DataType::Blob))
    )
}

/// Whether a column that checks `data_type` accepts `lit` after it applies
/// its affinity. NULL passes the type check; NOT NULL is another check,
/// which SQLite counts as one that can stop the statement.
fn accepts(data_type: DataType, lit: &Literal) -> bool {
    match data_type {
        DataType::Integer => match lit {
            Literal::Null | Literal::Integer(_) | Literal::Boolean(_) => true,
            Literal::Real(real) => is_whole(*real),
            Literal::Text(text) => {
                !text.contains(['e', 'E']) && numeric_text(text).is_some_and(is_whole)
            }
            Literal::Blob(_) => false,
        },
        DataType::Real => match lit {
            Literal::Null | Literal::Integer(_) | Literal::Boolean(_) => true,
            Literal::Real(real) => real.is_finite(),
            Literal::Text(text) => numeric_text(text).is_some(),
            Literal::Blob(_) => false,
        },
        DataType::Text => match lit {
            Literal::Null
            | Literal::Integer(_)
            | Literal::Real(_)
            | Literal::Text(_)
            | Literal::Boolean(_) => true,
            Literal::Blob(_) => false,
        },
        DataType::Blob => match lit {
            Literal::Null | Literal::Blob(_) => true,
            Literal::Integer(_) | Literal::Real(_) | Literal::Text(_) | Literal::Boolean(_) => {
                false
            }
        },
        DataType::Null | DataType::Numeric | DataType::Any | DataType::Boolean => {
            unreachable!("checked_type_of gives only INTEGER, REAL, TEXT or BLOB")
        }
    }
}

/// Whether `real` is a whole number below 2^53. Above 2^53, the f64 that
/// `numeric_text` parses can differ from the text, so the generator uses
/// only smaller values. SQLite itself converts whole values up to the i64
/// range.
fn is_whole(real: f64) -> bool {
    real.fract() == 0.0 && real.abs() < 9_007_199_254_740_992.0
}

/// The number that `text` holds when the affinity of a numeric column
/// converts it: digits with a sign, a point or an exponent, between spaces.
/// Other text, which SQLite can also convert, counts as not numeric, so
/// that the caller writes a value that surely fits.
fn numeric_text(text: &str) -> Option<f64> {
    let number = text.trim_matches(' ');
    if !number.contains(|c: char| c.is_ascii_digit())
        || !number
            .chars()
            .all(|c| c.is_ascii_digit() || "+-.eE".contains(c))
    {
        return None;
    }
    number.parse::<f64>().ok().filter(|value| value.is_finite())
}

/// Whether `column` of `table` is in one of its keys or in one of its
/// foreign keys.
fn is_key_column(schema: &Schema, table: &Table, column: &str) -> bool {
    table.foreign_key_of_column(column).is_some()
        || schema
            .candidate_keys(table)
            .iter()
            .any(|key| key.iter().any(|c| c == column))
}

/// A literal from the small key range `1..=max_key_value` in the form of
/// `data_type`: 3, 3.0 or '3'. Types without such a form get a random
/// literal.
fn generate_key_literal(ctx: &mut Context, data_type: DataType, policy: &Policy) -> Literal {
    let max = policy.foreign_key_config.max_key_value.max(1);
    match data_type {
        DataType::Integer | DataType::Numeric | DataType::Any => {
            Literal::Integer(ctx.gen_i64_range(1, max))
        }
        DataType::Real => Literal::Real(ctx.gen_i64_range(1, max) as f64),
        DataType::Text => Literal::Text(ctx.gen_i64_range(1, max).to_string()),
        DataType::Blob | DataType::Null | DataType::Boolean => {
            generate_literal(ctx, data_type, policy)
        }
    }
}

/// `lit` in another form of the same number, in SQLite, with
/// `ForeignKeyConfig::number_like_key_probability`. The type affinity of a
/// column of type `data_type`, or of the parent column it references, turns
/// the new form back into the number: '01', ' 1', '+1', '1.0' or 1.0 for 1
/// in a numeric column, and 1 for '1' in a TEXT column. Foreign key checks
/// compare child and parent values after the parent's affinity converts
/// them, so these forms test that conversion. Other literals stay as they
/// are.
fn in_number_like_form(
    ctx: &mut Context,
    policy: &Policy,
    data_type: DataType,
    lit: Literal,
) -> Literal {
    let probability = policy.foreign_key_config.number_like_key_probability;
    if policy.dialect != Dialect::Sqlite || probability <= 0.0 {
        return lit;
    }
    let Some(number) = integral_value(&lit) else {
        return lit;
    };
    if !ctx.gen_bool_with_prob(probability) {
        return lit;
    }
    let forms = number_like_forms(number, data_type);
    ctx.choose(&forms).cloned().unwrap_or(lit)
}

/// The integer that `lit` holds, when it is an integer, an integral real,
/// or a text that reads as one, and a real holds it exactly: beyond 2^53
/// the forms '1.0' and 1.0 would name another number.
fn integral_value(lit: &Literal) -> Option<i64> {
    const EXACT: i64 = 1 << 53;
    let number = match lit {
        Literal::Integer(n) => *n,
        Literal::Real(r) => real_to_integer(*r)?,
        Literal::Text(text) => real_to_integer(text.trim().parse::<f64>().ok()?)?,
        Literal::Null | Literal::Blob(_) | Literal::Boolean(_) => return None,
    };
    (-EXACT < number && number < EXACT).then_some(number)
}

fn real_to_integer(real: f64) -> Option<i64> {
    (real.fract() == 0.0 && real.abs() < i64::MAX as f64).then_some(real as i64)
}

/// The forms of `number` that a column of type `data_type` stores as the
/// same value, or that the parent's affinity converts to it: texts that
/// read as the number and an integral real for a numeric column, the
/// integer for a TEXT column. Empty for types without such forms.
fn number_like_forms(number: i64, data_type: DataType) -> Vec<Literal> {
    match data_type {
        DataType::Integer | DataType::Real | DataType::Numeric | DataType::Any => {
            let digits = number.unsigned_abs();
            // A negative number has no '+' form; '-3' is its plain text.
            let (minus, explicit_sign) = if number < 0 { ("-", "-") } else { ("", "+") };
            vec![
                Literal::Text(format!("{minus}0{digits}")),
                Literal::Text(format!(" {number}")),
                Literal::Text(format!("{explicit_sign}{digits}")),
                Literal::Text(format!("{number}.0")),
                Literal::Real(number as f64),
            ]
        }
        DataType::Text => vec![Literal::Integer(number)],
        DataType::Blob | DataType::Null | DataType::Boolean => Vec::new(),
    }
}

/// With `ForeignKeyConfig::key_where_probability`, a WHERE condition for a
/// DELETE or UPDATE of `table` that compares a key column with a value the
/// column holds, so that writes to parents hit referenced rows. `None` when
/// the condition is not wanted or the table has no key column.
pub(super) fn generate_key_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> Option<Expr> {
    let policy = generator.policy();
    let probability = policy.foreign_key_config.key_where_probability;
    if probability <= 0.0 || !ctx.gen_bool_with_prob(probability) {
        return None;
    }
    let schema = generator.schema();
    let key_columns: Vec<ColumnDef> = table
        .filterable_columns()
        .filter(|c| is_key_column(schema, table, &c.name))
        .cloned()
        .collect();
    let column = ctx.choose(&key_columns)?.clone();
    let value =
        match ctx.choose_stored_literal(&stored_literal_table_key(policy, table), &column.name) {
            Some(lit) => lit,
            None => generate_key_literal(ctx, column.data_type, policy),
        };
    let value = in_number_like_form(ctx, policy, column.data_type, value);
    let column_ref = Expr::column_ref(ctx, None, column.name);
    let value = Expr::literal(ctx, value);
    Some(Expr::binary_op(ctx, column_ref, BinOp::Eq, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::ast::{ConflictClause, CreateTableStmt, Stmt, TriggerStmt, UpsertAction};
    use crate::generate::fk_trigger::generate_key_table_trigger;
    use crate::generate::stmt::{generate_create_table, generate_insert, generate_update};
    use crate::known_gap::AvoidedGaps;
    use crate::schema::SchemaBuilder;

    /// A schema with parents in the main database and in `aux`, with a
    /// primary key, a UNIQUE column and a composite UNIQUE constraint.
    fn parent_schema() -> crate::Schema {
        SchemaBuilder::new()
            .database("aux")
            .table(
                Table::new(
                    "p",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("code", DataType::Text).unique(),
                        ColumnDef::new("a", DataType::Real),
                        ColumnDef::new("b", DataType::Text),
                    ],
                )
                .with_unique_key(vec!["a".to_string(), "b".to_string()]),
            )
            .table(
                Table::new(
                    "q",
                    vec![ColumnDef::new("id", DataType::Integer).primary_key()],
                )
                .in_database("aux"),
            )
            .build()
    }

    /// Every foreign key of a CREATE TABLE: its child columns and clause.
    fn foreign_keys_of(stmt: &CreateTableStmt) -> Vec<(Vec<String>, &ForeignKeyClause)> {
        let mut keys: Vec<(Vec<String>, &ForeignKeyClause)> = stmt
            .columns
            .iter()
            .filter_map(|c| c.references.as_ref().map(|r| (vec![c.name.clone()], r)))
            .collect();
        for constraint in &stmt.constraints {
            match constraint {
                TableConstraint::ForeignKey {
                    columns,
                    references,
                } => keys.push((columns.clone(), references)),
                TableConstraint::PrimaryKey(_) | TableConstraint::Unique(_) => {}
            }
        }
        keys
    }

    /// One CREATE TABLE per seed, without shape building, which may add a
    /// reference to a table that does not exist yet (see `fk_shapes`).
    fn create_tables(mut policy: Policy, seeds: std::ops::Range<u64>) -> Vec<CreateTableStmt> {
        policy.foreign_key_config.build_missing_shapes = false;
        let generator: SqlGen<Full> = SqlGen::new(parent_schema(), policy);
        seeds
            .map(|seed| {
                let mut ctx = Context::new_with_seed(seed);
                match generate_create_table(&generator, &mut ctx) {
                    Ok(Stmt::CreateTable(stmt)) => stmt,
                    other => panic!("seed {seed}: expected CREATE TABLE, got {other:?}"),
                }
            })
            .collect()
    }

    #[test]
    fn sqlite_foreign_keys_reference_a_key_in_the_child_database() {
        let mut policy = Policy::default().with_foreign_keys();
        policy.create_table_config.foreign_key_probability = 1.0;
        let schema = parent_schema();
        let mut deferred = 0;
        let mut cross_type = 0;
        for stmt in create_tables(policy, 0..300) {
            let (database, table) = match stmt.table.split_once('.') {
                Some((database, table)) => (Some(database), table),
                None if stmt.temporary.is_some() => (Some("temp"), stmt.table.as_str()),
                None => (None, stmt.table.as_str()),
            };
            for (columns, references) in foreign_keys_of(&stmt) {
                assert_eq!(references.parent_schema, None, "{stmt}");
                deferred += usize::from(references.deferred);
                if references.parent_table == table {
                    continue;
                }
                let parent = schema
                    .table_in_database(&references.parent_table, database)
                    .unwrap_or_else(|| panic!("parent not in the child database: {stmt}"));
                let key = if references.parent_columns.is_empty() {
                    vec!["id".to_string()]
                } else {
                    references.parent_columns.clone()
                };
                assert!(schema.candidate_keys(parent).contains(&key), "{stmt}");
                for (child, parent_column) in columns.iter().zip(&key) {
                    let child_type = stmt.columns.iter().find(|c| &c.name == child).unwrap();
                    let parent_type = parent.columns.iter().find(|c| &c.name == parent_column);
                    cross_type +=
                        usize::from(parent_type.map(|c| c.data_type) != Some(child_type.data_type));
                }
            }
        }
        assert!(deferred > 0, "no DEFERRABLE foreign key in 300 tables");
        assert!(cross_type > 0, "no cross-type foreign key in 300 tables");
    }

    #[test]
    fn postgres_foreign_keys_have_equal_types_and_no_deferral() {
        let mut policy = Policy::default()
            .with_dialect(Dialect::Postgres)
            .with_foreign_keys();
        policy.create_table_config.foreign_key_probability = 1.0;
        let schema = parent_schema();
        let mut qualified = 0;
        for stmt in create_tables(policy, 0..300) {
            for (columns, references) in foreign_keys_of(&stmt) {
                assert!(!references.deferred, "{stmt}");
                let Some(parent) = schema.tables.iter().find(|t| {
                    t.name == references.parent_table && t.database == references.parent_schema
                }) else {
                    continue;
                };
                qualified += usize::from(references.parent_schema.is_some());
                let key = if references.parent_columns.is_empty() {
                    vec!["id".to_string()]
                } else {
                    references.parent_columns.clone()
                };
                for (child, parent_column) in columns.iter().zip(&key) {
                    let child = stmt.columns.iter().find(|c| &c.name == child).unwrap();
                    let parent = parent.columns.iter().find(|c| &c.name == parent_column);
                    assert_eq!(parent.map(|c| c.data_type), Some(child.data_type), "{stmt}");
                }
            }
        }
        assert!(
            qualified > 0,
            "no foreign key to a parent in another schema"
        );
    }

    #[test]
    fn upserts_name_a_key_of_the_table() {
        let mut policy = Policy::default().with_foreign_keys();
        policy.insert_config.upsert_probability = 1.0;
        let generator: SqlGen<Full> = SqlGen::new(parent_schema(), policy);
        let mut upserts = 0;
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            let Ok(Stmt::Insert(insert)) = generate_insert(&generator, &mut ctx) else {
                panic!("seed {seed}: expected INSERT");
            };
            let upsert = insert.upsert.as_ref().expect("every table has a key");
            let table = generator
                .schema()
                .tables
                .iter()
                .find(|t| t.qualified_name() == insert.table)
                .unwrap();
            assert!(
                generator
                    .schema()
                    .candidate_keys(table)
                    .contains(&upsert.target),
                "{insert}"
            );
            upserts += 1;
        }
        assert_eq!(upserts, 200);
    }

    #[test]
    fn child_values_often_hit_a_stored_parent_key() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "p",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            ))
            .table(
                Table::new(
                    "c",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("pid", DataType::Integer),
                    ],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["pid".to_string()],
                    parent_database: None,
                    parent_table: "p".to_string(),
                    parent_columns: vec!["id".to_string()],
                    on_delete: FkAction::Cascade,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            )
            .build();
        let mut policy = Policy::default().with_foreign_keys();
        policy.insert_config.upsert_probability = 0.0;
        policy.insert_config.cte_probability = 0.0;
        policy.insert_config.expression_value_probability = 0.0;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let (mut hits, mut child_values) = (0, 0);
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.remember_stored_literal("p", "id", &Literal::Integer(424242));
            let Ok(Stmt::Insert(insert)) = generate_insert(&generator, &mut ctx) else {
                panic!("seed {seed}: expected INSERT");
            };
            let Some(position) = insert.columns.iter().position(|c| c == "pid") else {
                continue;
            };
            if insert.table != "c" {
                continue;
            }
            for row in &insert.values {
                child_values += 1;
                // A number-like form of the parent value hits it too.
                hits += usize::from(matches!(
                    &row[position],
                    Expr::Literal(lit) if integral_value(lit) == Some(424242)
                ));
            }
        }
        assert!(
            hits * 2 > child_values,
            "{hits} of {child_values} child values hit the parent key"
        );
    }

    #[test]
    fn sqlite_key_values_take_number_like_forms() {
        // An INTEGER parent key, and a TEXT child column that references it.
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "p",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            ))
            .table(
                Table::new(
                    "c",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("pid", DataType::Text),
                    ],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["pid".to_string()],
                    parent_database: None,
                    parent_table: "p".to_string(),
                    parent_columns: vec!["id".to_string()],
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            )
            .build();
        let mut policy = Policy::default().with_foreign_keys();
        policy.foreign_key_config.number_like_key_probability = 1.0;
        policy.foreign_key_config.null_value_probability = 0.0;
        policy.literal_config.null_probability = 0.0;
        policy.insert_config.upsert_probability = 0.0;
        policy.insert_config.cte_probability = 0.0;
        policy.insert_config.expression_value_probability = 0.0;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut forms: HashSet<&str> = HashSet::new();
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.remember_stored_literal("p", "id", &Literal::Integer(7));
            let Ok(Stmt::Insert(insert)) = generate_insert(&generator, &mut ctx) else {
                panic!("seed {seed}: expected INSERT");
            };
            for row in &insert.values {
                for (column, value) in insert.columns.iter().zip(row) {
                    let Expr::Literal(lit) = value else {
                        panic!("not a literal: {insert}");
                    };
                    match (column.as_str(), lit) {
                        // An INTEGER key gets a text or real form of a
                        // number, or an integer that no real holds exactly.
                        ("id", Literal::Real(_)) => {
                            assert!(integral_value(lit).is_some(), "{insert}");
                            forms.insert("real");
                        }
                        ("id", Literal::Text(text)) => {
                            assert!(integral_value(lit).is_some(), "{insert}");
                            forms.insert(match text.trim_start_matches('-') {
                                t if t.starts_with(' ') => "leading space",
                                t if t.starts_with('+') => "plus sign",
                                t if t.ends_with(".0") => "decimal text",
                                t if t.starts_with('0') => "leading zero",
                                _ => "plain text",
                            });
                        }
                        ("id", Literal::Integer(_)) => {
                            assert!(integral_value(lit).is_none(), "{insert}");
                        }
                        // The TEXT child column gets the integer of a
                        // number, or a text that is not one.
                        ("pid", Literal::Integer(_)) => {
                            forms.insert("integer for TEXT");
                        }
                        ("pid", Literal::Text(_)) => {
                            assert!(integral_value(lit).is_none(), "{insert}");
                        }
                        _ => panic!("{column} = {lit}: {insert}"),
                    }
                }
            }
        }
        for form in [
            "real",
            "leading space",
            "plus sign",
            "decimal text",
            "leading zero",
            "integer for TEXT",
        ] {
            assert!(forms.contains(form), "no {form} in {forms:?}");
        }
    }

    #[test]
    fn default_policy_generates_no_foreign_keys_or_upserts() {
        for stmt in create_tables(Policy::default(), 0..300) {
            assert!(foreign_keys_of(&stmt).is_empty(), "{stmt}");
            assert!(stmt.constraints.is_empty(), "{stmt}");
        }
        let generator: SqlGen<Full> = SqlGen::new(parent_schema(), Policy::default());
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(Stmt::Insert(insert)) = generate_insert(&generator, &mut ctx) {
                assert!(insert.upsert.is_none(), "{insert}");
            }
        }
    }

    #[test]
    fn a_recreated_parent_has_a_primary_key_as_wide_as_the_keys_to_it() {
        // `c` references the primary key of the dropped table `gone` with
        // two columns. It names no parent columns, as SQLite reports a
        // foreign key written `REFERENCES gone`.
        let schema = SchemaBuilder::new()
            .table(
                Table::new(
                    "c",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("x", DataType::Integer),
                        ColumnDef::new("y", DataType::Text),
                    ],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["x".to_string(), "y".to_string()],
                    parent_database: None,
                    parent_table: "gone".to_string(),
                    parent_columns: Vec::new(),
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            )
            .build();
        let mut policy = Policy::default().with_foreign_keys();
        policy.foreign_key_config.recreate_parent_probability = 1.0;
        policy.foreign_key_config.build_missing_shapes = false;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut recreated = 0;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            let Ok(Stmt::CreateTable(stmt)) = generate_create_table(&generator, &mut ctx) else {
                panic!("seed {seed}: expected CREATE TABLE");
            };
            // A table in another database is a new table.
            if stmt.table != "gone" {
                continue;
            }
            recreated += 1;
            let width = stmt
                .constraints
                .iter()
                .find_map(|constraint| match constraint {
                    TableConstraint::PrimaryKey(key) => Some(key.len()),
                    TableConstraint::Unique(_) | TableConstraint::ForeignKey { .. } => None,
                })
                .unwrap_or_else(|| stmt.columns.iter().filter(|c| c.primary_key).count());
            assert_eq!(width, 2, "{stmt}");
        }
        assert!(recreated > 0, "no seed created `gone` again");
    }

    #[test]
    fn writes_in_a_transaction_fit_checked_types_while_the_gap_is_avoided() {
        // `s` is STRICT. Its INTEGER column `n` references the TEXT key of
        // `p`, which holds 'x1', so a child value from the parent does not
        // fit `n`. Expressions can have any type too. A single-row INSERT
        // OR REPLACE deletes the conflicting row before the type check.
        let integer_pk = || ColumnDef::new("id", DataType::Integer).primary_key();
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "p",
                vec![
                    integer_pk(),
                    ColumnDef::new("code", DataType::Text).unique(),
                ],
            ))
            .table(
                Table::new_strict(
                    "s",
                    vec![
                        integer_pk(),
                        ColumnDef::new("n", DataType::Integer),
                        ColumnDef::new("r", DataType::Real),
                        ColumnDef::new("t", DataType::Text),
                        ColumnDef::new("b", DataType::Blob),
                    ],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["n".to_string()],
                    parent_database: None,
                    parent_table: "p".to_string(),
                    parent_columns: vec!["code".to_string()],
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            )
            .build();
        // The checked values, those that do not fit, and the checked values
        // of single-row INSERT OR REPLACE statements.
        let misfits = |avoided| {
            let mut policy = Policy {
                avoided_gaps: avoided,
                ..Policy::default().with_foreign_keys()
            };
            policy.insert_config.or_replace_probability = 0.3;
            let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
            let table = generator.schema().tables[1].clone();
            let (mut checked, mut misfits) = (0, 0);
            let mut check = |column: &String, expr: &Expr| {
                let column = table.columns.iter().find(|c| &c.name == column).unwrap();
                if let Some(data_type) = checked_type(&table, column) {
                    checked += 1;
                    misfits +=
                        usize::from(!matches!(expr, Expr::Literal(lit) if accepts(data_type, lit)));
                }
            };
            let mut single_replaces = 0;
            for seed in 0..300 {
                let mut ctx = Context::new_with_seed(seed);
                ctx.transaction_mut().apply(&Stmt::Begin);
                ctx.remember_stored_literal("p", "code", &Literal::Text("x1".to_string()));
                if let Ok(Stmt::Insert(insert)) = generate_insert(&generator, &mut ctx) {
                    if insert.table == "s" {
                        if insert.values.len() == 1
                            && matches!(insert.conflict, Some(ConflictClause::Replace))
                        {
                            single_replaces += 1;
                        }
                        for row in &insert.values {
                            insert
                                .columns
                                .iter()
                                .zip(row)
                                .for_each(|(c, e)| check(c, e));
                        }
                        if let Some(UpsertAction::Update { sets, .. }) =
                            insert.upsert.as_ref().map(|upsert| &upsert.action)
                        {
                            // `excluded` holds values that passed the checks.
                            sets.iter()
                                .filter(|(_, e)| !matches!(e, Expr::ColumnRef(_)))
                                .for_each(|(c, e)| check(c, e));
                        }
                    }
                }
                if let Ok(Stmt::Update(update)) = generate_update(&generator, &mut ctx) {
                    if update.table == "s" {
                        update.sets.iter().for_each(|(c, e)| check(c, e));
                    }
                }
            }
            (checked, misfits, single_replaces)
        };
        let (checked, avoided_misfits, single_replaces) = misfits(AvoidedGaps::all());
        assert!(checked > 0 && single_replaces > 0);
        assert_eq!(avoided_misfits, 0);
        assert!(misfits(AvoidedGaps::none()).1 > 0);
    }

    #[test]
    fn new_strict_tables_keep_checked_types_while_the_gap_is_avoided() {
        // `p` is not STRICT, so its key `code` can hold any value, and a
        // deferred ON UPDATE CASCADE key from a checked column to it can
        // fail. Its stored 'x1' becomes the DEFAULT of a SET DEFAULT child
        // column.
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "p",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("code", DataType::Text).unique(),
                ],
            ))
            .build();
        let misfits = |avoided| {
            let mut policy = Policy {
                avoided_gaps: avoided,
                ..Policy::default().with_foreign_keys()
            };
            policy.create_table_config.strict_probability = 1.0;
            policy.create_table_config.foreign_key_probability = 1.0;
            policy.create_table_config.default_probability = 0.5;
            policy.foreign_key_config.deferred_probability = 1.0;
            let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
            let (mut defaults, mut cascades) = (0, 0);
            for seed in 0..300 {
                let mut ctx = Context::new_with_seed(seed);
                ctx.remember_stored_literal("p", "code", &Literal::Text("x1".to_string()));
                let Ok(Stmt::CreateTable(create)) = generate_create_table(&generator, &mut ctx)
                else {
                    continue;
                };
                let checked = |name: &str| {
                    let column = create.columns.iter().find(|c| c.name == name)?;
                    checked_type_of(true, column.primary_key, column.data_type)
                };
                for column in &create.columns {
                    if let (Some(data_type), Some(default)) =
                        (checked(&column.name), &column.default)
                    {
                        defaults += usize::from(
                            !matches!(default, Expr::Literal(lit) if accepts(data_type, lit)),
                        );
                    }
                }
                for (child_columns, clause) in foreign_keys_of(&create) {
                    cascades += usize::from(
                        clause.parent_table == "p"
                            && clause.parent_columns == ["code"]
                            && clause.on_update == Some(FkAction::Cascade)
                            && clause.deferred
                            && child_columns.iter().any(|c| checked(c).is_some()),
                    );
                }
            }
            (defaults, cascades)
        };
        assert_eq!(misfits(AvoidedGaps::all()), (0, 0));
        let (defaults, cascades) = misfits(AvoidedGaps::none());
        assert!(defaults > 0 && cascades > 0, "{defaults} {cascades}");
    }

    #[test]
    fn key_table_triggers_copy_no_value_that_fails_a_type_check_while_the_gap_is_avoided() {
        // A trigger on `c` that inserts the text `NEW.x` into the key of
        // `p` makes SQLite 3.50.2 keep the row of `c` when the copy fails
        // the type check of the parent column and the key is deferred. With
        // an immediate key, the key check of the statement counts as a check
        // that ends it with ABORT, so SQLite undoes the row.
        let schema = |strict: bool, key: &str, deferred: bool| {
            let columns = vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("k", DataType::Integer).unique(),
            ];
            let parent = if strict {
                Table::new_strict("p", columns)
            } else {
                Table::new("p", columns)
            };
            let child = Table::new(
                "c",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("x", DataType::Text),
                ],
            )
            .with_foreign_key(ForeignKey {
                columns: vec!["x".to_string()],
                parent_database: None,
                parent_table: "p".to_string(),
                parent_columns: vec![key.to_string()],
                on_delete: FkAction::NoAction,
                on_update: FkAction::NoAction,
                deferred,
            });
            SchemaBuilder::new().table(parent).table(child).build()
        };
        // The INSERTs of a trigger body into `p`.
        let parent_inserts = |schema: &crate::Schema, avoided| {
            let mut policy = Policy {
                avoided_gaps: avoided,
                ..Policy::default().with_foreign_keys()
            };
            policy.foreign_key_config.key_table_trigger_probability = 1.0;
            let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
            (0..300)
                .filter_map(|seed| {
                    generate_key_table_trigger(&generator, &mut Context::new_with_seed(seed))
                })
                .filter(|trigger| {
                    matches!(&trigger.body[..], [TriggerStmt::Insert(insert)] if insert.table == "p")
                })
                .count()
        };
        for (strict, key) in [(true, "k"), (false, "id")] {
            let deferred = schema(strict, key, true);
            assert_eq!(parent_inserts(&deferred, AvoidedGaps::all()), 0, "{key}");
            assert!(parent_inserts(&deferred, AvoidedGaps::none()) > 0, "{key}");
            let immediate = schema(strict, key, false);
            assert!(parent_inserts(&immediate, AvoidedGaps::all()) > 0, "{key}");
        }
    }

    #[test]
    fn cross_type_keys_keep_their_types_and_drop_cascade_while_the_action_gap_is_avoided() {
        // `amount` is a numeric key that is not the rowid. Every drawn action
        // is CASCADE, and only `FkShape::CrossType` gives a child another
        // type.
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "parent",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("amount", DataType::Integer).unique(),
                ],
            ))
            .build();
        let mut policy = Policy::default().with_foreign_keys();
        policy.create_table_config.foreign_key_probability = 1.0;
        let config = &mut policy.foreign_key_config;
        config.column_constraint_probability = 1.0;
        config.self_reference_probability = 0.0;
        config.cross_type_probability = 0.0;
        config.omit_action_probability = 0.0;
        config.restrict_cascade_pair_probability = 0.0;
        config.action_weights = crate::policy::FkActionWeights {
            no_action: 0,
            restrict: 0,
            set_null: 0,
            set_default: 0,
            cascade: 1,
        };
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let (mut text_children, mut cascading_text_children) = (0, 0);
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Ok(Stmt::CreateTable(create)) = generate_create_table(&generator, &mut ctx) else {
                continue;
            };
            for column in &create.columns {
                let Some(references) = &column.references else {
                    continue;
                };
                if references.parent_table == "parent"
                    && references.parent_columns == ["amount"]
                    && column.data_type == DataType::Text
                {
                    text_children += 1;
                    if references.on_delete == Some(FkAction::Cascade)
                        || references.on_update == Some(FkAction::Cascade)
                    {
                        cascading_text_children += 1;
                    }
                }
            }
        }
        assert!(text_children > 0);
        assert_eq!(cascading_text_children, 0);
    }
}
