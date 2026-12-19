//! Triggers that fire themselves again: a trigger whose body writes its own
//! table, a trigger whose body writes a table whose trigger writes the first
//! table back, and a DELETE trigger, which INSERT OR REPLACE and UPDATE OR
//! REPLACE fire with PRAGMA recursive_triggers ON when they delete a row.
//! With the PRAGMA ON, an engine runs such a body again inside itself, up to
//! a depth limit. With it OFF, a trigger does not fire while it runs.
//!
//! A bounded trigger fires only while a column of the row is in a small
//! range (its WHEN clause), and its body writes the value of that column
//! plus one, so that every chain of firings ends after a few levels. An
//! unbounded trigger has no such bound, so that a statement that fires it
//! with the PRAGMA ON fails with "too many levels of trigger recursion".
//!
//! Everything here follows `TriggerConfig::recursive_probability`. With the
//! default config nothing here runs and no RNG draw happens.

use crate::SqlGen;
use crate::ast::{
    BinOp, ConflictClause, CreateTriggerStmt, DeleteStmt, Expr, InsertStmt, Literal, Stmt,
    TriggerEvent, TriggerEventKind, TriggerStmt, TriggerTiming, UpdateStmt,
};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::generate::fk_trigger::row_value;
use crate::generate::view_trigger::{add_required_values, log_insert};
use crate::known_gap::KnownGap;
use crate::policy::Dialect;
use crate::schema::{ColumnDef, DataType, Schema, Table};

/// The kinds of recursive triggers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recursion {
    /// An INSERT trigger that inserts a row into its own table.
    SelfInsert,
    /// An UPDATE trigger that updates its own table: the same row, or the
    /// row with the next key.
    SelfUpdate,
    /// A DELETE trigger that deletes the next row of its own table.
    SelfDelete,
    /// A trigger that writes another table, whose own trigger writes the
    /// first table back when the generator built one before.
    Mutual,
    /// A DELETE trigger, which a REPLACE fires when PRAGMA
    /// recursive_triggers is ON. Its body sometimes writes the row that is
    /// being deleted.
    DeleteForReplace,
}

/// The most triggers of a table for one event whose bodies write the same
/// table. A write fires each of them, and each of their writes fires them
/// again, so the number of writes of a chain grows as a power of this
/// number. With 7 such triggers, one INSERT ran 29 s in sqlite3.
const MAX_TRIGGERS_OF_A_CHAIN: usize = 2;

impl Recursion {
    const ALL: [(Recursion, u32); 5] = [
        (Recursion::SelfInsert, 20),
        (Recursion::SelfUpdate, 15),
        (Recursion::SelfDelete, 15),
        (Recursion::Mutual, 25),
        (Recursion::DeleteForReplace, 25),
    ];
}

/// With `TriggerConfig::recursive_probability`, in SQLite, a trigger that
/// fires itself again (see the module documentation). `None` when no such
/// trigger is wanted or the schema has no table for it.
pub(super) fn generate_recursive_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Option<CreateTriggerStmt> {
    let policy = generator.policy();
    let probability = policy.trigger_config.recursive_probability;
    if policy.dialect != Dialect::Sqlite || probability <= 0.0 {
        return None;
    }
    if !ctx.gen_bool_with_prob(probability) {
        return None;
    }
    let schema = generator.schema();
    // A body names tables without their database, so the tables of a
    // trigger are in the main database, or in the temp database for a TEMP
    // trigger.
    let tables: Vec<&Table> = schema
        .tables
        .iter()
        .filter(|t| !t.columns.is_empty() && matches!(t.database.as_deref(), None | Some("temp")))
        .collect();
    let table = *ctx.choose(&tables)?;
    let weights: Vec<u32> = Recursion::ALL.iter().map(|(_, w)| *w).collect();
    let kind = Recursion::ALL[ctx.weighted_index(&weights)?].0;
    let unbounded = matches!(kind, Recursion::SelfInsert | Recursion::SelfUpdate)
        && ctx.gen_bool_with_prob(policy.trigger_config.unbounded_recursion_probability);
    let builder = Builder {
        generator,
        schema,
        table,
        unbounded,
    };
    let (timing, event, when_clause, body) = match kind {
        Recursion::SelfInsert => builder.self_insert(ctx),
        Recursion::SelfUpdate => builder.self_update(ctx),
        Recursion::SelfDelete => builder.self_delete(ctx),
        Recursion::Mutual => builder.mutual(ctx),
        Recursion::DeleteForReplace => builder.delete_for_replace(ctx),
    };
    if triggers_of_chain(schema, table, &event, &body) >= MAX_TRIGGERS_OF_A_CHAIN {
        return None;
    }
    // Only a trigger that the generator gives marks the statement, because
    // the caller generates another trigger when it gets none.
    ctx.require_prepare_agreement();
    let config = &policy.trigger_config;
    Some(CreateTriggerStmt {
        name: format!(
            "trg_{}_{}",
            table.name,
            ctx.gen_range(policy.identifier_config.name_suffix_range)
        ),
        table: table.name.clone(),
        timing,
        event,
        for_each_row: ctx.gen_bool_with_prob(config.for_each_row_probability),
        when_clause,
        body,
        if_not_exists: ctx.gen_bool_with_prob(config.if_not_exists_probability),
        temporary: table.database.as_deref() == Some("temp"),
    })
}

/// The number of triggers of `table` for the event of `event` whose bodies
/// write a table that `body` writes (see [MAX_TRIGGERS_OF_A_CHAIN]).
fn triggers_of_chain(
    schema: &Schema,
    table: &Table,
    event: &TriggerEvent,
    body: &[TriggerStmt],
) -> usize {
    let event = TriggerEventKind::from(event);
    let written: Vec<&str> = body
        .iter()
        .filter_map(|stmt| match stmt {
            TriggerStmt::Insert(insert) => Some(insert.table.as_str()),
            TriggerStmt::Update(update) => Some(update.table.as_str()),
            TriggerStmt::Delete(delete) => Some(delete.table.as_str()),
            TriggerStmt::Select(_) => None,
        })
        .collect();
    schema
        .triggers_on(&table.name, table.database.as_deref())
        .iter()
        .filter(|trigger| {
            trigger.definition.as_ref().is_some_and(|definition| {
                definition.event == event
                    && definition
                        .writes
                        .iter()
                        .any(|name| written.contains(&name.as_str()))
            })
        })
        .count()
}

/// The parts of a CREATE TRIGGER that a builder makes.
type TriggerParts = (TriggerTiming, TriggerEvent, Option<Expr>, Vec<TriggerStmt>);

/// What the builders of the kinds of recursive triggers use.
struct Builder<'a, C: Capabilities> {
    generator: &'a SqlGen<C>,
    schema: &'a Schema,
    /// The table of the trigger.
    table: &'a Table,
    /// Leave out the bound of the trigger.
    unbounded: bool,
}

impl<C: Capabilities> Builder<'_, C> {
    /// `[AFTER|BEFORE] INSERT ON t WHEN NEW.k BETWEEN lo AND hi BEGIN INSERT
    /// INTO t (k, ...) VALUES (NEW.k + 1, ...); END`.
    fn self_insert(&self, ctx: &mut Context) -> TriggerParts {
        let counter = counter_column(ctx, self.table);
        let when = self.bound(ctx, "NEW", &counter);
        let insert = self.insert_next(ctx, self.table, &counter, &counter);
        (
            choose_timing(ctx),
            TriggerEvent::Insert,
            when,
            vec![TriggerStmt::Insert(insert)],
        )
    }

    /// `AFTER UPDATE [OF k] ON t WHEN NEW.k BETWEEN lo AND hi BEGIN UPDATE t
    /// SET k = NEW.k + 1 WHERE <the row, or the row with the next key>;
    /// END`.
    fn self_update(&self, ctx: &mut Context) -> TriggerParts {
        let counter = counter_column(ctx, self.table);
        let when = self.bound(ctx, "NEW", &counter);
        let update = UpdateStmt {
            with_clause: None,
            table: self.table.name.clone(),
            alias: None,
            sets: vec![(counter.name.clone(), next_value(ctx, "NEW", &counter.name))],
            from: None,
            joins: Vec::new(),
            where_clause: Some(row_or_next_row(ctx, self.table, "NEW")),
            conflict: None,
            returning: None,
            not_indexed: false,
        };
        let event = if ctx.gen_bool() {
            TriggerEvent::Update(vec![counter.name.clone()])
        } else {
            TriggerEvent::Update(Vec::new())
        };
        (
            choose_timing(ctx),
            event,
            when,
            vec![TriggerStmt::Update(update)],
        )
    }

    /// `[AFTER|BEFORE] DELETE ON t [WHEN OLD.k BETWEEN lo AND hi] BEGIN
    /// DELETE FROM t WHERE k = OLD.k + 1; END`: the deletes go on while the
    /// table has the next row.
    fn self_delete(&self, ctx: &mut Context) -> TriggerParts {
        let counter = counter_column(ctx, self.table);
        let when = if ctx.gen_bool() {
            self.bound(ctx, "OLD", &counter)
        } else {
            None
        };
        let delete = DeleteStmt {
            with_clause: None,
            table: self.table.name.clone(),
            where_clause: Some(next_row(ctx, &counter, "OLD")),
            returning: None,
        };
        (
            choose_timing(ctx),
            TriggerEvent::Delete,
            when,
            vec![TriggerStmt::Delete(delete)],
        )
    }

    /// A trigger on t that writes another table u with the value of a
    /// column of t plus one. When a trigger on u writes t, the two fire each
    /// other.
    fn mutual(&self, ctx: &mut Context) -> TriggerParts {
        let partners: Vec<&Table> = self
            .schema
            .tables
            .iter()
            .filter(|u| {
                u.name != self.table.name
                    && u.database == self.table.database
                    && !u.columns.is_empty()
            })
            .collect();
        let writes_back: Vec<&Table> = partners
            .iter()
            .copied()
            .filter(|u| {
                self.schema
                    .triggers_on(&u.name, u.database.as_deref())
                    .iter()
                    .any(|trigger| {
                        trigger
                            .definition
                            .as_ref()
                            .is_some_and(|d| d.writes.contains(&self.table.name))
                    })
            })
            .collect();
        let other = if !writes_back.is_empty() && ctx.gen_bool_with_prob(0.8) {
            *ctx.choose(&writes_back).expect("not empty")
        } else {
            match ctx.choose(&partners) {
                Some(other) => *other,
                // A schema with one table: the trigger writes its own table.
                None => self.table,
            }
        };
        let counter = counter_column(ctx, self.table);
        let other_counter = counter_column(ctx, other);
        match ctx.gen_range(10) {
            0..=4 => {
                let when = self.bound(ctx, "NEW", &counter);
                let insert = self.insert_next(ctx, other, &other_counter, &counter);
                (
                    TriggerTiming::After,
                    TriggerEvent::Insert,
                    when,
                    vec![TriggerStmt::Insert(insert)],
                )
            }
            5..=7 => {
                let when = self.bound(ctx, "NEW", &counter);
                let target = match (other.single_primary_key(), self.table.single_primary_key()) {
                    (Some(other_key), Some(key)) => {
                        let left = Expr::column_ref(ctx, None, other_key.name.clone());
                        let right = row_value(ctx, "NEW", &key.name);
                        Expr::binary_op(ctx, left, BinOp::Eq, right)
                    }
                    _ => next_row(ctx, &other_counter, "NEW"),
                };
                let update = UpdateStmt {
                    with_clause: None,
                    table: other.name.clone(),
                    alias: None,
                    sets: vec![(
                        other_counter.name.clone(),
                        next_value(ctx, "NEW", &counter.name),
                    )],
                    from: None,
                    joins: Vec::new(),
                    where_clause: Some(target),
                    conflict: None,
                    returning: None,
                    not_indexed: false,
                };
                (
                    TriggerTiming::After,
                    TriggerEvent::Update(vec![counter.name.clone()]),
                    when,
                    vec![TriggerStmt::Update(update)],
                )
            }
            _ => {
                let left = Expr::column_ref(ctx, None, other_counter.name.clone());
                let right = next_value(ctx, "OLD", &counter.name);
                let delete = DeleteStmt {
                    with_clause: None,
                    table: other.name.clone(),
                    where_clause: Some(Expr::binary_op(ctx, left, BinOp::Eq, right)),
                    returning: None,
                };
                (
                    TriggerTiming::After,
                    TriggerEvent::Delete,
                    None,
                    vec![TriggerStmt::Delete(delete)],
                )
            }
        }
    }

    /// A `[BEFORE|AFTER] DELETE` trigger whose body logs the old row in
    /// another table, deletes from it, or changes or deletes the row that
    /// is being deleted.
    fn delete_for_replace(&self, ctx: &mut Context) -> TriggerParts {
        let others: Vec<&Table> = self
            .schema
            .tables
            .iter()
            .filter(|u| {
                u.name != self.table.name
                    && u.database == self.table.database
                    && !u.columns.is_empty()
            })
            .collect();
        let timing = choose_timing(ctx);
        let body = match (ctx.gen_range(4), ctx.choose(&others).copied()) {
            (0, Some(other)) => {
                // Log the old row in another table.
                TriggerStmt::Insert(log_insert(
                    self.generator,
                    ctx,
                    other,
                    "OLD",
                    &self.table.columns,
                    |_| None,
                ))
            }
            (1, Some(other)) => {
                let counter = counter_column(ctx, self.table);
                let other_counter = counter_column(ctx, other);
                let left = Expr::column_ref(ctx, None, other_counter.name);
                let right = row_value(ctx, "OLD", &counter.name);
                TriggerStmt::Delete(DeleteStmt {
                    with_clause: None,
                    table: other.name.clone(),
                    where_clause: Some(Expr::binary_op(ctx, left, BinOp::Eq, right)),
                    returning: None,
                })
            }
            (2, _) => {
                // Change the row that is being deleted.
                let counter = counter_column(ctx, self.table);
                TriggerStmt::Update(UpdateStmt {
                    with_clause: None,
                    table: self.table.name.clone(),
                    alias: None,
                    sets: vec![(counter.name.clone(), next_value(ctx, "OLD", &counter.name))],
                    from: None,
                    joins: Vec::new(),
                    where_clause: Some(same_row(ctx, self.table, "OLD")),
                    conflict: None,
                    returning: None,
                    not_indexed: false,
                })
            }
            _ => {
                // Delete the row that is being deleted, which a REPLACE
                // then no longer finds.
                TriggerStmt::Delete(DeleteStmt {
                    with_clause: None,
                    table: self.table.name.clone(),
                    where_clause: Some(same_row(ctx, self.table, "OLD")),
                    returning: None,
                })
            }
        };
        (timing, TriggerEvent::Delete, None, vec![body])
    }

    /// [`chain_bound`] for the counter of the trigger; `None` for an
    /// unbounded trigger.
    fn bound(&self, ctx: &mut Context, row: &str, counter: &ColumnDef) -> Option<Expr> {
        if self.unbounded {
            return None;
        }
        Some(chain_bound(self.generator, ctx, row, &counter.name))
    }

    /// `INSERT INTO table (counter, ...) VALUES (NEW.source + 1, ...)`,
    /// sometimes with OR IGNORE, so that a key that exists does not fail the
    /// statement. The other columns that need a value get one.
    fn insert_next(
        &self,
        ctx: &mut Context,
        table: &Table,
        counter: &ColumnDef,
        source: &ColumnDef,
    ) -> InsertStmt {
        let mut columns = vec![counter.name.clone()];
        let mut row = vec![next_value(ctx, "NEW", &source.name)];
        add_required_values(self.generator, ctx, table, &mut columns, &mut row);
        let gap = KnownGap::StrictTypeCheckBeforeRowidConflict;
        let mut conflict = ctx
            .gen_bool_with_prob(0.3)
            .then_some(ConflictClause::Ignore);
        if conflict.is_some() && table.strict && self.generator.policy().avoids(gap) {
            ctx.record_avoided_gap(gap);
            conflict = None;
        }
        InsertStmt {
            with_clause: None,
            table: table.name.clone(),
            columns,
            values: vec![row],
            select: None,
            conflict,
            upsert: None,
            returning: None,
        }
    }
}

/// AFTER most of the time, BEFORE otherwise.
fn choose_timing(ctx: &mut Context) -> TriggerTiming {
    if ctx.gen_bool_with_prob(0.3) {
        TriggerTiming::Before
    } else {
        TriggerTiming::After
    }
}

/// The column whose value a chain of firings adds one to: a numeric column
/// that is not the primary key when the table has one, otherwise any column.
fn counter_column(ctx: &mut Context, table: &Table) -> ColumnDef {
    let numeric = |c: &&ColumnDef| {
        matches!(
            c.data_type,
            DataType::Integer | DataType::Real | DataType::Numeric | DataType::Any
        )
    };
    let plain: Vec<&ColumnDef> = table
        .columns
        .iter()
        .filter(numeric)
        .filter(|c| !c.primary_key)
        .collect();
    if let Some(column) = ctx.choose(&plain) {
        return (*column).clone();
    }
    let any_numeric: Vec<&ColumnDef> = table.columns.iter().filter(numeric).collect();
    match ctx.choose(&any_numeric) {
        Some(column) => (*column).clone(),
        None => ctx
            .choose(&table.columns)
            .expect("the table has columns")
            .clone(),
    }
}

/// The row `row` of `table`, or the row whose primary key is one more.
fn row_or_next_row(ctx: &mut Context, table: &Table, row: &str) -> Expr {
    match table.single_primary_key() {
        Some(key) if ctx.gen_bool_with_prob(0.3) => {
            let left = Expr::column_ref(ctx, None, key.name.clone());
            let right = next_value(ctx, row, &key.name);
            Expr::binary_op(ctx, left, BinOp::Eq, right)
        }
        _ => same_row(ctx, table, row),
    }
}

/// The condition that finds the row `row` (NEW or OLD) of `table`: by its
/// primary key, or by its rowid.
fn same_row(ctx: &mut Context, table: &Table, row: &str) -> Expr {
    let key = table
        .single_primary_key()
        .map(|c| c.name.clone())
        .unwrap_or_else(|| "rowid".to_string());
    let left = Expr::column_ref(ctx, None, key.clone());
    let right = row_value(ctx, row, &key);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// `counter = row.counter + 1`: the next row of a chain.
fn next_row(ctx: &mut Context, counter: &ColumnDef, row: &str) -> Expr {
    let left = Expr::column_ref(ctx, None, counter.name.clone());
    let right = next_value(ctx, row, &counter.name);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// `row.column BETWEEN lo AND hi`, a small range that ends a chain of
/// firings whose writes add one to `column`.
pub(super) fn chain_bound<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    row: &str,
    column: &str,
) -> Expr {
    let config = &generator.policy().foreign_key_config;
    let low = ctx.gen_i64_range(0, config.max_key_value.max(8));
    let high = low + ctx.gen_i64_range(1, 5);
    let value = row_value(ctx, row, column);
    let low = Expr::literal(ctx, Literal::Integer(low));
    let high = Expr::literal(ctx, Literal::Integer(high));
    Expr::between(ctx, value, low, high, false)
}

/// `row.column + 1`.
pub(super) fn next_value(ctx: &mut Context, row: &str, column: &str) -> Expr {
    let value = row_value(ctx, row, column);
    let one = Expr::literal(ctx, Literal::Integer(1));
    Expr::binary_op(ctx, value, BinOp::Add, one)
}

/// Generate `PRAGMA recursive_triggers`: set ON half of the time, OFF a
/// quarter of the time, and read it a quarter of the time.
pub(super) fn generate_pragma_recursive_triggers(ctx: &mut Context) -> Stmt {
    ctx.require_prepare_agreement();
    let value = match ctx.gen_range(4) {
        0 => None,
        1 => Some(false),
        _ => Some(true),
    };
    Stmt::PragmaRecursiveTriggers(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::policy::Policy;
    use crate::schema::SchemaBuilder;

    fn schema() -> Schema {
        let table = |name: &str| {
            Table::new(
                name,
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("k", DataType::Integer),
                    ColumnDef::new("v", DataType::Text).not_null(),
                ],
            )
        };
        SchemaBuilder::new()
            .table(table("a"))
            .table(table("b"))
            .build()
    }

    fn recursive_triggers(unbounded: f64) -> Vec<CreateTriggerStmt> {
        let mut policy = Policy::default();
        policy.trigger_config.recursive_probability = 1.0;
        policy.trigger_config.unbounded_recursion_probability = unbounded;
        let generator: SqlGen<Full> = SqlGen::new(schema(), policy);
        (0..300)
            .map(|seed| {
                let mut ctx = Context::new_with_seed(seed);
                let trigger = generate_recursive_trigger(&generator, &mut ctx).expect("a trigger");
                assert!(ctx.take_prepare_agreement());
                trigger
            })
            .collect()
    }

    #[test]
    fn no_recursive_trigger_and_no_draw_without_the_probability() {
        let generator: SqlGen<Full> = SqlGen::new(schema(), Policy::default());
        let mut ctx = Context::new_with_seed(7);
        assert!(generate_recursive_trigger(&generator, &mut ctx).is_none());
        let mut fresh = Context::new_with_seed(7);
        assert_eq!(ctx.gen_range(1_000_000), fresh.gen_range(1_000_000));
    }

    #[test]
    fn bounded_triggers_write_a_value_plus_one_in_a_small_range() {
        let mut bounded = 0;
        for trigger in recursive_triggers(0.0) {
            let sql = trigger.to_string();
            let writes_next = sql.contains(" + 1");
            match &trigger.when_clause {
                Some(Expr::Between(between)) => {
                    let (
                        Expr::Literal(Literal::Integer(low)),
                        Expr::Literal(Literal::Integer(high)),
                    ) = (&between.low, &between.high)
                    else {
                        panic!("{sql}");
                    };
                    assert!(high - low <= 5, "{sql}");
                    assert!(writes_next, "{sql}");
                    bounded += 1;
                }
                Some(other) => panic!("{other} is not a bound: {sql}"),
                // A DELETE chain ends with the rows of the table.
                None => assert!(
                    matches!(trigger.event, TriggerEvent::Delete),
                    "an unbounded trigger: {sql}"
                ),
            }
            assert!(!sql.contains("main.") && !sql.contains("temp."), "{sql}");
        }
        assert!(bounded > 100, "{bounded}");
    }

    #[test]
    fn unbounded_triggers_have_no_bound() {
        let unbounded = recursive_triggers(1.0)
            .iter()
            .filter(|t| {
                t.when_clause.is_none()
                    && matches!(t.event, TriggerEvent::Insert | TriggerEvent::Update(_))
            })
            .count();
        assert!(unbounded > 50, "{unbounded}");
    }

    #[test]
    fn mutual_triggers_write_the_table_whose_trigger_writes_back() {
        use crate::ast::TriggerEventKind;
        use crate::schema::{Trigger, TriggerDefinition};
        let mut schema = schema();
        schema.triggers.push(
            Trigger::new("trg_b", "b").with_definition(TriggerDefinition {
                timing: TriggerTiming::After,
                event: TriggerEventKind::Insert,
                update_of: Vec::new(),
                writes: vec!["a".to_string()],
            }),
        );
        let mut policy = Policy::default();
        policy.trigger_config.recursive_probability = 1.0;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut writes_b = 0;
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let trigger = generate_recursive_trigger(&generator, &mut ctx).unwrap();
            if trigger.table == "a" && trigger.to_string().contains("INTO b ") {
                writes_b += 1;
            }
        }
        assert!(writes_b > 10, "{writes_b}");
    }

    #[test]
    fn no_third_trigger_of_a_table_and_event_that_writes_the_same_table() {
        use crate::schema::{Trigger, TriggerDefinition};
        let mut schema = schema();
        for name in ["trg_a_1", "trg_a_2"] {
            schema
                .triggers
                .push(Trigger::new(name, "a").with_definition(TriggerDefinition {
                    timing: TriggerTiming::After,
                    event: TriggerEventKind::Insert,
                    update_of: Vec::new(),
                    writes: vec!["a".to_string()],
                }));
        }
        let mut policy = Policy::default();
        policy.trigger_config.recursive_probability = 1.0;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let (mut refused, mut other) = (0, 0);
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            match generate_recursive_trigger(&generator, &mut ctx) {
                Some(trigger) => {
                    let sql = trigger.to_string();
                    assert!(
                        !(trigger.table == "a"
                            && trigger.event == TriggerEvent::Insert
                            && sql.contains("INSERT INTO a ")),
                        "{sql}"
                    );
                    other += 1;
                }
                None => {
                    assert!(!ctx.take_prepare_agreement());
                    refused += 1;
                }
            }
        }
        assert!(refused > 10 && other > 100, "{refused} {other}");
    }

    #[test]
    fn pragma_recursive_triggers_sets_and_reads_the_flag() {
        let mut seen = std::collections::HashSet::new();
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            seen.insert(generate_pragma_recursive_triggers(&mut ctx).to_string());
        }
        let expected = [
            "PRAGMA recursive_triggers",
            "PRAGMA recursive_triggers = ON",
            "PRAGMA recursive_triggers = OFF",
        ];
        assert_eq!(seen, expected.iter().map(|s| s.to_string()).collect());
    }
}
