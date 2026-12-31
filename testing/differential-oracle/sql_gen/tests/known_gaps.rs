//! Each avoided known gap keeps its construct out of the generated SQL, and
//! the construct comes back when nothing is avoided.

use sql_gen::ast::{AlterTableAction, CreateTableStmt, ForeignKeyClause, Stmt, TableConstraint};
use sql_gen::generate::stmt::{
    PG_MAX_IDENTIFIER_BYTES, generate_alter_table, generate_create_index, generate_create_table,
    generate_create_trigger, generate_drop_table, generate_statement,
};
use sql_gen::generate::typed::pg_type_name;
use sql_gen::schema::Trigger;
use sql_gen::{
    AvoidedGaps, ColumnDef, Context, DataType, Dialect, FkAction, ForeignKey, Full, Index,
    KnownGap, Policy, Schema, SchemaBuilder, SqlGen, StmtWeights, Table,
};

const SEEDS: std::ops::Range<u64> = 0..300;

fn postgres(avoided: AvoidedGaps) -> Policy {
    Policy {
        avoided_gaps: avoided,
        ..Policy::default().with_dialect(Dialect::Postgres)
    }
}

/// Generate one statement with `generate` for every seed, and return the
/// statements with the number of changes that avoiding `gap` made.
fn generate_all(
    schema: &Schema,
    policy: Policy,
    gap: KnownGap,
    generate: fn(&SqlGen<Full>, &mut Context) -> Result<Stmt, sql_gen::GenError>,
) -> (Vec<Stmt>, usize) {
    let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
    let mut avoided = 0;
    let statements = SEEDS
        .map(|seed| {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate(&generator, &mut ctx).expect("the statement is generated");
            avoided += ctx.avoided_gap_count(gap);
            stmt
        })
        .collect();
    (statements, avoided)
}

/// A parent with a UNIQUE column and an indexed column, and a child that
/// references it.
fn parent_and_child() -> Schema {
    SchemaBuilder::new()
        .table(Table::new(
            "parent",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("code", DataType::Text).unique(),
                ColumnDef::new("indexed", DataType::Integer),
                ColumnDef::new("free", DataType::Integer),
            ],
        ))
        .table(
            Table::new(
                "child",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("parent_id", DataType::Integer),
                    ColumnDef::new("note", DataType::Text),
                ],
            )
            .with_foreign_key(ForeignKey {
                columns: vec!["parent_id".to_string()],
                parent_database: None,
                parent_table: "parent".to_string(),
                parent_columns: vec!["id".to_string()],
                on_delete: FkAction::Cascade,
                on_update: FkAction::NoAction,
                deferred: false,
            }),
        )
        .index(Index::new(
            "parent_indexed",
            "parent",
            vec!["indexed".to_string()],
        ))
        .build()
}

fn alter_policy(avoided: AvoidedGaps, add_column: u32, drop_column: u32) -> Policy {
    let mut policy = postgres(avoided);
    let weights = &mut policy.alter_table_config.action_weights;
    weights.rename_table = 0;
    weights.rename_column = 0;
    weights.add_column = add_column;
    weights.drop_column = drop_column;
    policy.alter_table_config.not_null_probability = 0.5;
    policy
}

#[test]
fn added_columns_are_nullable_while_the_gap_is_avoided() {
    let not_null_columns = |avoided| {
        let (statements, count) = generate_all(
            &parent_and_child(),
            alter_policy(avoided, 1, 0),
            KnownGap::TursopgRefusesAddColumnNotNull,
            generate_alter_table,
        );
        let not_null = statements
            .iter()
            .filter(|stmt| {
                matches!(stmt, Stmt::AlterTable(alter)
                    if matches!(&alter.action, AlterTableAction::AddColumn(column) if column.not_null))
            })
            .count();
        (not_null, count)
    };
    let (not_null, count) = not_null_columns(AvoidedGaps::all());
    assert_eq!(not_null, 0);
    assert!(count > 0);
    assert!(not_null_columns(AvoidedGaps::none()).0 > 0);
}

#[test]
fn constrained_columns_are_not_dropped_while_the_gap_is_avoided() {
    let constrained_drops = |avoided| {
        let (statements, count) = generate_all(
            &parent_and_child(),
            alter_policy(avoided, 0, 1),
            KnownGap::TursopgRefusesDropConstrainedColumn,
            generate_alter_table,
        );
        let drops = statements
            .iter()
            .filter(|stmt| {
                matches!(stmt, Stmt::AlterTable(alter) if matches!(
                    &alter.action,
                    AlterTableAction::DropColumn(column)
                        if ["code", "indexed", "parent_id"].contains(&column.as_str())
                ))
            })
            .count();
        (drops, count)
    };
    let (drops, count) = constrained_drops(AvoidedGaps::all());
    assert_eq!(drops, 0);
    assert!(count > 0);
    assert!(constrained_drops(AvoidedGaps::none()).0 > 0);
}

#[test]
fn index_names_fit_postgres_identifiers_while_the_gap_is_avoided() {
    let long_name = format!("tbl_{}", "x".repeat(PG_MAX_IDENTIFIER_BYTES - 8));
    let schema = SchemaBuilder::new()
        .table(Table::new(
            long_name,
            vec![ColumnDef::new("id", DataType::Integer).primary_key()],
        ))
        .build();
    let longest_name = |avoided| {
        let (statements, count) = generate_all(
            &schema,
            postgres(avoided),
            KnownGap::TursopgKeepsLongIdentifiers,
            generate_create_index,
        );
        let longest = statements
            .iter()
            .filter_map(|stmt| match stmt {
                Stmt::CreateIndex(index) => Some(index.name.len()),
                _ => None,
            })
            .max()
            .unwrap_or(0);
        (longest, count)
    };
    let (longest, count) = longest_name(AvoidedGaps::all());
    assert!(longest <= PG_MAX_IDENTIFIER_BYTES, "{longest}");
    assert!(count > 0);
    assert!(longest_name(AvoidedGaps::none()).0 > PG_MAX_IDENTIFIER_BYTES);
}

#[test]
fn functions_missing_in_tursopg_are_not_called_while_the_gap_is_avoided() {
    const MISSING: [&str; 6] = [
        "initcap(",
        "md5(",
        "left(",
        "right(",
        "bool_and(",
        "bool_or(",
    ];
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "t",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("name", DataType::Text),
                ColumnDef::new("flag", DataType::Boolean),
            ],
        ))
        .build();
    let missing_calls = |avoided| {
        let mut policy = postgres(avoided);
        policy.select_config.group_by_probability = 0.5;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::TursopgMissingFunctions,
            |generator, ctx| generator.select_stmt(ctx),
        );
        let calls = statements
            .iter()
            .map(|stmt| stmt.to_string())
            .filter(|sql| MISSING.iter().any(|name| sql.contains(name)))
            .count();
        (calls, count)
    };
    let (calls, count) = missing_calls(AvoidedGaps::all());
    assert_eq!(calls, 0);
    assert!(count > 0);
    assert!(missing_calls(AvoidedGaps::none()).0 > 0);
}

/// The foreign keys of a CREATE TABLE in the order of its text: the column
/// REFERENCES clauses, then the table constraints.
fn foreign_keys(stmt: &CreateTableStmt) -> Vec<&ForeignKeyClause> {
    let columns = stmt
        .columns
        .iter()
        .filter_map(|column| column.references.as_ref());
    let constraints = stmt
        .constraints
        .iter()
        .filter_map(|constraint| match constraint {
            TableConstraint::ForeignKey { references, .. } => Some(references),
            TableConstraint::Unique(_) | TableConstraint::PrimaryKey(_) => None,
        });
    columns.chain(constraints).collect()
}

#[test]
fn a_table_has_one_deferral_mode_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("code", DataType::Text).unique(),
            ],
        ))
        .table(Table::new(
            "q",
            vec![ColumnDef::new("id", DataType::Integer).primary_key()],
        ))
        .build();
    let mixed_tables = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        policy.foreign_key_config.max_per_table = 3;
        policy.foreign_key_config.deferred_probability = 0.5;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::FailedStatementKeepsDeferredViolations,
            generate_create_table,
        );
        let mixed = statements
            .iter()
            .filter(|stmt| match stmt {
                Stmt::CreateTable(create) => {
                    let modes: Vec<bool> = foreign_keys(create)
                        .iter()
                        .map(|references| references.deferred)
                        .collect();
                    modes.contains(&true) && modes.contains(&false)
                }
                _ => false,
            })
            .count();
        (mixed, count)
    };
    let (mixed, count) = mixed_tables(AvoidedGaps::all());
    assert_eq!(mixed, 0);
    assert!(count > 0);
    assert!(mixed_tables(AvoidedGaps::none()).0 > 0);
}

/// Every CREATE TABLE of `statements`.
fn created_tables(statements: &[Stmt]) -> impl Iterator<Item = &CreateTableStmt> {
    statements.iter().filter_map(|stmt| match stmt {
        Stmt::CreateTable(create) => Some(create),
        _ => None,
    })
}

/// A PostgreSQL foreign key policy that declares every foreign key on its
/// column, and gives columns limited types when it can.
fn postgres_foreign_keys(avoided: AvoidedGaps) -> Policy {
    let mut policy = Policy {
        avoided_gaps: avoided,
        ..Policy::default()
            .with_dialect(Dialect::Postgres)
            .with_foreign_keys()
    };
    policy.create_table_config.foreign_key_probability = 1.0;
    policy.foreign_key_config.column_constraint_probability = 1.0;
    policy.postgres_config.limited_type_probability = 1.0;
    policy
}

#[test]
fn children_hold_every_parent_value_while_the_gap_is_avoided() {
    // The parent's type names are unknown to the context, so they count as
    // the widest types of their families.
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "parent",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("code", DataType::Text).unique(),
                ColumnDef::new("amount", DataType::Numeric).unique(),
            ],
        ))
        .build();
    let narrow_children = |avoided| {
        let mut policy = postgres_foreign_keys(avoided);
        policy.foreign_key_config.self_reference_probability = 0.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::TursopgChecksValuesOnlyWhenWriting,
            generate_create_table,
        );
        let narrow = created_tables(&statements)
            .flat_map(|create| &create.columns)
            .filter(|column| {
                column
                    .references
                    .as_ref()
                    .is_some_and(|references| references.parent_table == "parent")
                    && column.type_name != pg_type_name(column.data_type)
            })
            .count();
        (narrow, count)
    };
    let (narrow, count) = narrow_children(AvoidedGaps::all());
    assert_eq!(narrow, 0);
    assert!(count > 0);
    assert!(narrow_children(AvoidedGaps::none()).0 > 0);
}

/// Whether a foreign key action changes or deletes the child rows.
fn changes_children(action: Option<FkAction>) -> bool {
    matches!(
        action,
        Some(FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault)
    )
}

#[test]
fn no_restrict_key_shares_its_parent_with_an_action_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("code", DataType::Text).unique(),
            ],
        ))
        .build();
    let paired_restricts = |avoided| {
        let mut policy = postgres_foreign_keys(avoided);
        policy.foreign_key_config.column_constraint_probability = 0.5;
        policy.foreign_key_config.max_per_table = 3;
        policy.foreign_key_config.restrict_cascade_pair_probability = 0.8;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::TursopgChecksRestrictFirst,
            generate_create_table,
        );
        // Keys before and after the RESTRICT key count alike.
        let paired = created_tables(&statements)
            .filter(|create| {
                let keys = foreign_keys(create);
                keys.iter().enumerate().any(|(index, key)| {
                    let events = [key.on_delete, key.on_update];
                    events.iter().enumerate().any(|(event, action)| {
                        *action == Some(FkAction::Restrict)
                            && (key.parent_table == create.table
                                || keys.iter().enumerate().any(|(other_index, other)| {
                                    other_index != index
                                        && other.parent_table == key.parent_table
                                        && changes_children(
                                            [other.on_delete, other.on_update][event],
                                        )
                                }))
                    })
                })
            })
            .count();
        (paired, count)
    };
    let (paired, count) = paired_restricts(AvoidedGaps::all());
    assert_eq!(paired, 0);
    assert!(count > 0);
    assert!(paired_restricts(AvoidedGaps::none()).0 > 0);
}

/// A table `p`, and a table `b` with an ON DELETE CASCADE key to `p`. So a
/// DELETE of `p` can also delete the rows of a table with an ON DELETE
/// CASCADE key to `b`.
fn cascade_chain_start() -> Schema {
    SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![ColumnDef::new("id", DataType::Integer).primary_key()],
        ))
        .table(
            Table::new(
                "b",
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
        .build()
}

/// The number of new tables, one for each seed after
/// [`cascade_chain_start`], with a key to `p` whose ON DELETE action is
/// `checked`, and an ON DELETE CASCADE key to `b`; and the number of
/// changes that avoiding `gap` made.
fn checked_cascade_chains(
    avoided: AvoidedGaps,
    gap: KnownGap,
    checked: fn(Option<FkAction>) -> bool,
) -> (usize, usize) {
    let mut policy = postgres_foreign_keys(avoided);
    policy.foreign_key_config.self_reference_probability = 0.0;
    policy.foreign_key_config.max_per_table = 3;
    policy.foreign_key_config.restrict_cascade_pair_probability = 0.8;
    let (statements, count) =
        generate_all(&cascade_chain_start(), policy, gap, generate_create_table);
    let chained = created_tables(&statements)
        .filter(|create| {
            let keys = foreign_keys(create);
            keys.iter()
                .any(|key| key.parent_table == "p" && checked(key.on_delete))
                && keys
                    .iter()
                    .any(|key| key.parent_table == "b" && key.on_delete == Some(FkAction::Cascade))
        })
        .count();
    (chained, count)
}

#[test]
fn no_restrict_key_to_a_parent_that_cascades_to_its_child_while_the_gap_is_avoided() {
    let gap = KnownGap::TursopgChecksRestrictFirst;
    let restrict = |action| action == Some(FkAction::Restrict);
    let (chained, count) = checked_cascade_chains(AvoidedGaps::all(), gap, restrict);
    assert_eq!(chained, 0);
    assert!(count > 0);
    assert!(checked_cascade_chains(AvoidedGaps::none(), gap, restrict).0 > 0);
}

/// Whether an ON DELETE action makes PostgreSQL check the key when its RI
/// trigger runs: NO ACTION, written or left out, and SET DEFAULT.
fn checks_on_delete(action: Option<FkAction>) -> bool {
    matches!(
        action,
        None | Some(FkAction::NoAction | FkAction::SetDefault)
    )
}

#[test]
fn no_no_action_key_shares_its_parent_with_a_cascade_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("code", DataType::Text).unique(),
            ],
        ))
        .build();
    let paired_checks = |avoided| {
        let mut policy = postgres_foreign_keys(avoided);
        policy.foreign_key_config.column_constraint_probability = 0.5;
        policy.foreign_key_config.max_per_table = 3;
        policy.foreign_key_config.restrict_cascade_pair_probability = 0.8;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::TursopgChecksNoActionAtStatementEnd,
            generate_create_table,
        );
        // Keys before and after the checked key count alike, and a key to
        // the table itself pairs with any CASCADE key of the table.
        let paired = created_tables(&statements)
            .filter(|create| {
                let keys = foreign_keys(create);
                keys.iter().any(|key| {
                    checks_on_delete(key.on_delete)
                        && keys.iter().any(|other| {
                            other.on_delete == Some(FkAction::Cascade)
                                && (other.parent_table == key.parent_table
                                    || key.parent_table == create.table)
                        })
                })
            })
            .count();
        (paired, count)
    };
    let (paired, count) = paired_checks(AvoidedGaps::all());
    assert_eq!(paired, 0);
    assert!(count > 0);
    assert!(paired_checks(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_no_action_key_to_a_parent_that_cascades_to_its_child_while_the_gap_is_avoided() {
    let gap = KnownGap::TursopgChecksNoActionAtStatementEnd;
    let (chained, count) = checked_cascade_chains(AvoidedGaps::all(), gap, checks_on_delete);
    assert_eq!(chained, 0);
    assert!(count > 0);
    assert!(checked_cascade_chains(AvoidedGaps::none(), gap, checks_on_delete).0 > 0);
}

#[test]
fn no_key_to_its_own_table_has_an_update_action_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![ColumnDef::new("id", DataType::Integer).primary_key()],
        ))
        .build();
    let acting_self_references = |avoided| {
        let mut policy = postgres_foreign_keys(avoided);
        policy.foreign_key_config.self_reference_probability = 0.8;
        policy.foreign_key_config.max_per_table = 3;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::TursopgRunsKeyActionsPerRow,
            generate_create_table,
        );
        let acting = created_tables(&statements)
            .flat_map(|create| {
                foreign_keys(create).into_iter().filter(|key| {
                    key.parent_table == create.table && changes_children(key.on_update)
                })
            })
            .count();
        (acting, count)
    };
    let (acting, count) = acting_self_references(AvoidedGaps::all());
    assert_eq!(acting, 0);
    assert!(count > 0);
    assert!(acting_self_references(AvoidedGaps::none()).0 > 0);
}

/// The INSERTs into `table` with `clause` (`OR REPLACE`, ...) that the
/// SQLite foreign key policy generates for every seed, with the number of
/// changes that avoiding `gap` made.
fn inserts_with_clause(
    avoided: AvoidedGaps,
    gap: KnownGap,
    table: &str,
    clause: &str,
) -> (usize, usize) {
    let mut strict = Table::new(
        "strict_table",
        vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("v", DataType::Integer),
        ],
    );
    strict.strict = true;
    let self_reference = Table::new(
        "tree",
        vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("up", DataType::Integer),
        ],
    )
    .with_foreign_key(ForeignKey {
        columns: vec!["up".to_string()],
        parent_database: None,
        parent_table: "tree".to_string(),
        parent_columns: vec!["id".to_string()],
        on_delete: FkAction::SetNull,
        on_update: FkAction::NoAction,
        deferred: false,
    });
    let schema = SchemaBuilder::new()
        .table(strict)
        .table(self_reference)
        .build();
    let mut policy = Policy {
        avoided_gaps: avoided,
        ..Policy::default().with_foreign_keys()
    };
    policy.insert_config.or_replace_probability = 0.4;
    policy.insert_config.or_ignore_probability = 0.4;
    policy.insert_config.cte_probability = 0.0;
    let (statements, count) = generate_all(
        &schema,
        policy,
        gap,
        sql_gen::generate::stmt::generate_insert,
    );
    let prefix = format!("INSERT {clause} INTO {table} ");
    let matching = statements
        .iter()
        .filter(|stmt| stmt.to_string().starts_with(&prefix))
        .count();
    (matching, count)
}

#[test]
fn conflict_clauses_that_show_a_gap_are_not_written_while_it_is_avoided() {
    let cases = [
        (
            KnownGap::ReplaceOrUpsertSkipsCheckInSqlite,
            "tree",
            "OR REPLACE",
        ),
        (
            KnownGap::StrictTypeCheckBeforeRowidConflict,
            "strict_table",
            "OR IGNORE",
        ),
    ];
    for (gap, table, clause) in cases {
        let (written, count) = inserts_with_clause(AvoidedGaps::all(), gap, table, clause);
        assert_eq!(written, 0, "{gap:?}");
        assert!(count > 0, "{gap:?}");
        let (written, _) = inserts_with_clause(AvoidedGaps::none(), gap, table, clause);
        assert!(written > 0, "{gap:?}");
    }
}

/// `q`, its CASCADE child `p`, the SET NULL child `c` of `p`, and `o`,
/// which no key uses. A write to `q` or `p` changes the parent table of
/// the SET NULL key.
fn set_null_chain() -> SchemaBuilder {
    let key = |column: &str, parent: &str, on_delete, on_update| ForeignKey {
        columns: vec![column.to_string()],
        parent_database: None,
        parent_table: parent.to_string(),
        parent_columns: vec!["id".to_string()],
        on_delete,
        on_update,
        deferred: false,
    };
    let table = |name: &str, column: &str| {
        Table::new(
            name,
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new(column, DataType::Integer),
            ],
        )
    };
    SchemaBuilder::new()
        .table(table("q", "v"))
        .table(table("p", "qid").with_foreign_key(key(
            "qid",
            "q",
            FkAction::Cascade,
            FkAction::NoAction,
        )))
        .table(table("c", "pid").with_foreign_key(key(
            "pid",
            "p",
            FkAction::NoAction,
            FkAction::SetNull,
        )))
        .table(table("o", "v"))
}

/// Whether `sql` has a statement that inserts into, updates or deletes
/// from the table `table`.
fn writes_table(sql: &str, table: &str) -> bool {
    [
        format!("INTO {table} "),
        format!("UPDATE {table} "),
        format!("DELETE FROM {table} "),
        format!("DELETE FROM {table};"),
    ]
    .iter()
    .any(|pattern| sql.contains(pattern.as_str()))
}

#[test]
fn no_trigger_body_changes_the_parent_of_a_set_null_key_while_the_gap_is_avoided() {
    // In SQLite, a write to `p` or `q` in a trigger body compiles the SET
    // NULL action of `c`, and a later check of that key in the same
    // statement can then read the action as the program that it is in.
    let schema = set_null_chain().build();
    let hiding_triggers = |avoided| {
        let (statements, count) = generate_all(
            &schema,
            Policy {
                avoided_gaps: avoided,
                ..Policy::default().with_foreign_keys()
            },
            KnownGap::ReplaceOrUpsertSkipsCheckInSqlite,
            generate_create_trigger,
        );
        let hiding = statements
            .iter()
            .map(ToString::to_string)
            .filter(|sql| {
                let body = sql.split_once(" BEGIN ").map_or("", |(_, body)| body);
                writes_table(body, "p") || writes_table(body, "q")
            })
            .count();
        let other_writes = statements
            .iter()
            .map(ToString::to_string)
            .filter(|sql| {
                let body = sql.split_once(" BEGIN ").map_or("", |(_, body)| body);
                writes_table(body, "c") || writes_table(body, "o")
            })
            .count();
        (hiding, other_writes, count)
    };
    let (hiding, other_writes, count) = hiding_triggers(AvoidedGaps::all());
    assert_eq!(hiding, 0);
    assert!(other_writes > 0);
    assert!(count > 0);
    assert!(hiding_triggers(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_new_set_null_key_references_a_table_that_a_trigger_changes_while_the_gap_is_avoided() {
    // A trigger body writes `q`, so it changes `q` and, through the CASCADE
    // key, `p`. A new SET NULL key to either would hide its own check.
    let schema = set_null_chain()
        .trigger(Trigger::new("o_trigger", "o").with_written_table("q"))
        .build();
    let set_null_keys = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::ReplaceOrUpsertSkipsCheckInSqlite,
            generate_create_table,
        );
        let to_table = |names: &[&str]| {
            created_tables(&statements)
                .flat_map(foreign_keys)
                .filter(|references| names.contains(&references.parent_table.as_str()))
                .filter(|references| {
                    references.on_delete == Some(FkAction::SetNull)
                        || references.on_update == Some(FkAction::SetNull)
                })
                .count()
        };
        (to_table(&["p", "q"]), to_table(&["c", "o"]), count)
    };
    let (changed_parents, other_parents, count) = set_null_keys(AvoidedGaps::all());
    assert_eq!(changed_parents, 0);
    assert!(other_parents > 0);
    assert!(count > 0);
    assert!(set_null_keys(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_multi_row_do_update_in_a_transaction_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "t",
            vec![
                ColumnDef::new("a", DataType::Integer).primary_key(),
                ColumnDef::new("b", DataType::Integer),
            ],
        ))
        .build();
    let gap = KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite;
    let multi_row_do_updates = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default()
        };
        policy.insert_config.upsert_probability = 1.0;
        policy.insert_config.upsert_do_nothing_probability = 0.0;
        policy.insert_config.cte_probability = 0.0;
        let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
        let mut count = 0;
        let mut written = 0;
        for seed in SEEDS {
            let mut ctx = Context::new_with_seed(seed);
            ctx.transaction_mut().apply(&Stmt::Begin);
            let sql = sql_gen::generate::stmt::generate_insert(&generator, &mut ctx)
                .expect("the statement is generated")
                .to_string();
            count += ctx.avoided_gap_count(gap);
            if sql.contains("DO UPDATE") && values_rows(&sql) > 1 {
                written += 1;
            }
        }
        (written, count)
    };
    let (written, count) = multi_row_do_updates(AvoidedGaps::all());
    assert_eq!(written, 0);
    assert!(count > 0);
    assert!(multi_row_do_updates(AvoidedGaps::none()).0 > 0);
}

/// The number of rows in the VALUES clause of the INSERT `sql`: the
/// parenthesized groups outside string literals, up to the first word after
/// them, such as ON CONFLICT.
fn values_rows(sql: &str) -> usize {
    let start = sql
        .find(" VALUES ")
        .expect("the INSERT has a VALUES clause")
        + " VALUES ".len();
    let mut rows = 0;
    let mut depth = 0usize;
    let mut in_string = false;
    for c in sql[start..].chars() {
        match c {
            '\'' => in_string = !in_string,
            _ if in_string => {}
            '(' => {
                if depth == 0 {
                    rows += 1;
                }
                depth += 1;
            }
            ')' => depth -= 1,
            c if depth == 0 && c.is_alphabetic() => break,
            _ => {}
        }
    }
    rows
}

#[test]
fn no_update_or_replace_of_a_parent_with_two_unique_indexes_while_the_gap_is_avoided() {
    // `t` has two UNIQUE indexes besides its INTEGER PRIMARY KEY, and a key
    // with or without an action references it.
    let parent = Table::new(
        "t",
        vec![
            ColumnDef::new("a", DataType::Integer).primary_key(),
            ColumnDef::new("d", DataType::Integer).unique(),
            ColumnDef::new("b", DataType::Integer),
        ],
    )
    .with_unique_key(vec!["a".to_string(), "b".to_string()]);
    let child = |on_update| {
        let columns = vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("x", DataType::Integer),
        ];
        Table::new("c", columns).with_foreign_key(ForeignKey {
            columns: vec!["x".to_string()],
            parent_database: None,
            parent_table: "t".to_string(),
            parent_columns: vec!["d".to_string()],
            on_delete: FkAction::NoAction,
            on_update,
            deferred: false,
        })
    };
    let gap = KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite;
    let replaces = |on_update, avoided| {
        let schema = SchemaBuilder::new()
            .table(parent.clone())
            .table(child(on_update))
            .build();
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default()
        };
        policy.update_config.or_replace_probability = 1.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            gap,
            sql_gen::generate::stmt::generate_update,
        );
        let written = statements
            .iter()
            .filter(|stmt| stmt.to_string().starts_with("UPDATE OR REPLACE t "))
            .count();
        (written, count)
    };

    let (written, count) = replaces(FkAction::Cascade, AvoidedGaps::all());
    assert_eq!(written, 0);
    assert!(count > 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(replaces(FkAction::Cascade, all_but_gap).0 > 0);
    // SQLite 3.50 shows the gap for a key without an action too.
    assert_eq!(replaces(FkAction::NoAction, AvoidedGaps::all()).0, 0);
    let update_or_replaces = |schema: &Schema| {
        let mut policy = Policy::default();
        policy.update_config.or_replace_probability = 1.0;
        let (statements, _) = generate_all(
            schema,
            policy,
            gap,
            sql_gen::generate::stmt::generate_update,
        );
        statements
            .iter()
            .filter(|stmt| stmt.to_string().starts_with("UPDATE OR REPLACE t "))
            .count()
    };
    let p = Table::new(
        "p",
        vec![ColumnDef::new("id", DataType::Integer).primary_key()],
    );
    // SQLite 3.50 also shows the gap when `t` has a key and no key
    // references `t`.
    let child_only = SchemaBuilder::new()
        .table(p.clone())
        .table(
            Table::new(
                "t",
                vec![
                    ColumnDef::new("a", DataType::Integer).primary_key(),
                    ColumnDef::new("d", DataType::Integer).unique(),
                    ColumnDef::new("b", DataType::Integer),
                    ColumnDef::new("f", DataType::Integer),
                ],
            )
            .with_unique_key(vec!["a".to_string(), "b".to_string()])
            .with_foreign_key(ForeignKey {
                columns: vec!["f".to_string()],
                parent_database: None,
                parent_table: "p".to_string(),
                parent_columns: vec!["id".to_string()],
                on_delete: FkAction::NoAction,
                on_update: FkAction::NoAction,
                deferred: false,
            }),
        )
        .build();
    assert_eq!(update_or_replaces(&child_only), 0);
    // Without a key of `t` or one that references `t`, nothing is avoided.
    let unrelated = SchemaBuilder::new().table(p).table(parent.clone()).build();
    assert!(update_or_replaces(&unrelated) > 0);

    // An UPDATE in a trigger on `c` uses the OR REPLACE of the INSERT that
    // fires it, so INSERT OR REPLACE into `c` can show the gap too.
    let inserts = |avoided| {
        let schema = SchemaBuilder::new()
            .table(parent.clone())
            .table(child(FkAction::Cascade))
            .trigger(Trigger::new("c_trigger", "c"))
            .build();
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default()
        };
        policy.insert_config.or_replace_probability = 1.0;
        let (statements, _) = generate_all(
            &schema,
            policy,
            gap,
            sql_gen::generate::stmt::generate_insert,
        );
        statements
            .iter()
            .filter(|stmt| stmt.to_string().starts_with("INSERT OR REPLACE INTO c "))
            .count()
    };
    assert_eq!(inserts(AvoidedGaps::all()), 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(inserts(all_but_gap) > 0);
}

/// The SQL of every UPDATE of `table` in `statements`.
fn updates_of<'a>(statements: &'a [Stmt], table: &'a str) -> impl Iterator<Item = String> + 'a {
    statements.iter().filter_map(move |stmt| match stmt {
        Stmt::Update(update) if update.table == table => Some(update.to_string()),
        _ => None,
    })
}

#[test]
fn no_update_returns_a_parent_key_with_a_numeric_child_while_the_gap_is_avoided() {
    // The INTEGER column `x` references the TEXT column `t.b`, and the TEXT
    // column `y` references the TEXT column `u.b`.
    let parent = |name: &str| {
        Table::new(
            name,
            vec![
                ColumnDef::new("a", DataType::Integer).primary_key(),
                ColumnDef::new("b", DataType::Text).unique(),
            ],
        )
    };
    let child = |name: &str, column: &str, data_type, parent: &str| {
        Table::new(name, vec![ColumnDef::new(column, data_type)]).with_foreign_key(ForeignKey {
            columns: vec![column.to_string()],
            parent_database: None,
            parent_table: parent.to_string(),
            parent_columns: vec!["b".to_string()],
            on_delete: FkAction::NoAction,
            on_update: FkAction::NoAction,
            deferred: false,
        })
    };
    let schema = SchemaBuilder::new()
        .table(parent("t"))
        .table(child("c", "x", DataType::Integer, "t"))
        .table(parent("u"))
        .table(child("d", "y", DataType::Text, "u"))
        .build();
    let gap = KnownGap::ChildScanConvertsNewParentKeyInBundledSqlite;
    let returned_keys = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.update_config.returning_probability = 1.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            gap,
            sql_gen::generate::stmt::generate_update,
        );
        let returns_b = |table| {
            updates_of(&statements, table)
                .filter(|sql| {
                    sql.split_once(" RETURNING ")
                        .is_some_and(|(_, columns)| columns.split(", ").any(|c| c == "b"))
                })
                .count()
        };
        (returns_b("t"), returns_b("u"), count)
    };
    let (numeric_child, text_child, count) = returned_keys(AvoidedGaps::all());
    assert_eq!(numeric_child, 0);
    assert!(text_child > 0);
    assert!(count > 0);
    assert!(returned_keys(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_or_replace_in_trigger_bodies_while_the_gap_is_avoided() {
    // Nothing references `t` yet, but a later statement can add a key with
    // an ON UPDATE action to it, and the trigger body runs after that.
    let schema = SchemaBuilder::new()
        .table(
            Table::new(
                "t",
                vec![
                    ColumnDef::new("a", DataType::Integer).primary_key(),
                    ColumnDef::new("d", DataType::Integer).unique(),
                    ColumnDef::new("b", DataType::Integer),
                ],
            )
            .with_unique_key(vec!["a".to_string(), "b".to_string()]),
        )
        .table(Table::new(
            "s",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("x", DataType::Integer),
            ],
        ))
        .build();
    let gap = KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite;
    let replaces = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default()
        };
        policy.update_config.or_replace_probability = 0.5;
        policy.insert_config.or_replace_probability = 0.5;
        let (statements, count) = generate_all(&schema, policy, gap, generate_create_trigger);
        let written = statements
            .iter()
            .filter(|stmt| stmt.to_string().contains("OR REPLACE"))
            .count();
        (written, count)
    };

    let (written, count) = replaces(AvoidedGaps::all());
    assert_eq!(written, 0);
    assert!(count > 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(replaces(all_but_gap).0 > 0);
}

#[test]
fn no_upsert_in_trigger_bodies_while_the_gap_is_avoided() {
    // No transaction is open when the trigger is created, but a multi-row
    // statement in a later transaction can fire it.
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "t",
            vec![
                ColumnDef::new("a", DataType::Integer).primary_key(),
                ColumnDef::new("b", DataType::Integer),
            ],
        ))
        .build();
    let gap = KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite;
    let upserts = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default()
        };
        policy.insert_config.upsert_probability = 1.0;
        policy.insert_config.cte_probability = 0.0;
        let (statements, count) = generate_all(&schema, policy, gap, generate_create_trigger);
        let written = statements
            .iter()
            .filter(|stmt| stmt.to_string().contains("ON CONFLICT"))
            .count();
        (written, count)
    };

    let (written, count) = upserts(AvoidedGaps::all());
    assert_eq!(written, 0);
    assert!(count > 0);
    assert!(upserts(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_defer_foreign_keys_off_in_a_transaction_while_the_gap_is_avoided() {
    let weights = StmtWeights {
        select: 0,
        begin: 2,
        commit: 1,
        rollback: 1,
        pragma_defer_foreign_keys: 4,
        ..StmtWeights::select_only()
    };
    let gap = KnownGap::RemovedForgottenOrphanUndercountsInSqlite;
    // Returns the number of `PRAGMA defer_foreign_keys = OFF` statements
    // written in a transaction and outside one.
    let run = |avoided| {
        let policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_stmt_weights(weights.clone())
        };
        let generator: SqlGen<Full> = SqlGen::new(parent_and_child(), policy);
        let mut ctx = Context::new_with_seed(5);
        let mut open = false;
        let (mut inside, mut outside) = (0, 0);
        for _ in 0..2000 {
            match generate_statement(&generator, &mut ctx).expect("the statement is generated") {
                Stmt::PragmaDeferForeignKeys(Some(false)) if open => inside += 1,
                Stmt::PragmaDeferForeignKeys(Some(false)) => outside += 1,
                Stmt::Begin => open = true,
                Stmt::Commit | Stmt::Rollback(None) => open = false,
                _ => {}
            }
        }
        (inside, outside, ctx.avoided_gap_count(gap))
    };

    let (inside, outside, avoided) = run(AvoidedGaps::all());
    assert_eq!(inside, 0);
    assert!(outside > 0);
    assert!(avoided > 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(run(all_but_gap).0 > 0);
}

#[test]
fn distinct_aggregates_cast_no_blob_to_text_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "t",
            vec![
                ColumnDef::new("b", DataType::Blob),
                ColumnDef::new("n", DataType::Integer),
            ],
        ))
        .build();
    let casts_of_the_column = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            stmt_weights: StmtWeights::select_only(),
            ..Policy::default()
        };
        policy.expr_config.aggregate_order_by_probability = 1.0;
        policy.expr_config.aggregate_distinct_probability = 1.0;
        policy.select_config.group_by_probability = 1.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::CastToTextReplacesInvalidUtf8,
            generate_statement,
        );
        let casts = statements
            .iter()
            .filter(|stmt| stmt.to_string().contains("(DISTINCT CAST(b AS TEXT)"))
            .count();
        (casts, count)
    };

    let (casts, avoided) = casts_of_the_column(AvoidedGaps::all());
    assert_eq!(casts, 0);
    assert!(avoided > 0);
    let (casts, avoided) = casts_of_the_column(AvoidedGaps::none());
    assert!(casts > 0);
    assert_eq!(avoided, 0);
}

#[test]
fn mvcc_inserts_write_the_rowid_while_the_gap_is_avoided() {
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "t",
            vec![ColumnDef::new("id", DataType::Integer).primary_key()],
        ))
        .build();
    let null_rowids = |mvcc| {
        let mut policy = Policy {
            mvcc,
            ..Policy::default()
        };
        policy.literal_config.null_probability = 0.5;
        policy.insert_config.cte_probability = 0.0;
        policy.insert_config.expression_value_probability = 0.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::MvccAssignsOtherRowids,
            sql_gen::generate::stmt::generate_insert,
        );
        let nulls = statements
            .iter()
            .filter(|stmt| stmt.to_string().contains("NULL"))
            .count();
        (nulls, count)
    };
    let (nulls, count) = null_rowids(true);
    assert_eq!(nulls, 0);
    assert!(count > 0);
    // Without MVCC the gap cannot show, so nothing changes.
    assert_eq!(null_rowids(false).1, 0);
    assert!(null_rowids(false).0 > 0);
}

#[test]
fn no_dropped_parent_that_a_trigger_inserts_into_is_created_again_while_the_gap_is_avoided() {
    // `c` references `gone`. A trigger body written while `gone` exists can
    // insert into it, and after `gone` is dropped, into a new `gone` without
    // its new INTEGER PRIMARY KEY.
    let child = Table::new(
        "c",
        vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("x", DataType::Integer),
        ],
    )
    .with_foreign_key(ForeignKey {
        columns: vec!["x".to_string()],
        parent_database: None,
        parent_table: "gone".to_string(),
        parent_columns: vec!["id".to_string()],
        on_delete: FkAction::NoAction,
        on_update: FkAction::NoAction,
        deferred: false,
    });
    let gone = Table::new(
        "gone",
        vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("y", DataType::Integer),
        ],
    );
    let gap = KnownGap::MvccAssignsOtherRowids;
    let policy = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            mvcc: true,
            ..Policy::default().with_foreign_keys()
        };
        policy.foreign_key_config.recreate_parent_probability = 1.0;
        policy.foreign_key_config.build_missing_shapes = false;
        policy.trigger_config.body_stmt_weights.update = 0;
        policy.trigger_config.body_stmt_weights.delete = 0;
        policy.trigger_config.body_stmt_weights.select = 0;
        policy
    };
    let before_drop = SchemaBuilder::new()
        .table(child.clone())
        .table(gone)
        .build();
    let after_drop = SchemaBuilder::new()
        .table(child)
        .trigger(Trigger::new("c_trigger", "c"))
        .build();
    // Returns how many seeds create `gone` again, among the seeds where a
    // generated trigger body inserts into `gone` first (or, without
    // `insert_first`, among all seeds).
    let recreated = |avoided: AvoidedGaps, insert_first: bool| {
        let writer: SqlGen<Full> = SqlGen::new(before_drop.clone(), policy(avoided.clone()));
        let creator: SqlGen<Full> = SqlGen::new(after_drop.clone(), policy(avoided));
        let mut seeds = 0;
        let mut created = 0;
        for seed in SEEDS {
            let mut ctx = Context::new_with_seed(seed);
            if insert_first {
                let trigger = generate_create_trigger(&writer, &mut ctx)
                    .expect("the trigger is generated")
                    .to_string();
                if !trigger.contains("INTO gone ") {
                    continue;
                }
            }
            seeds += 1;
            let stmt = generate_create_table(&creator, &mut ctx).expect("the table is generated");
            if matches!(stmt, Stmt::CreateTable(create) if create.table == "gone") {
                created += 1;
            }
        }
        assert!(seeds > 0);
        created
    };

    assert_eq!(recreated(AvoidedGaps::all(), true), 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(recreated(all_but_gap, true) > 0);
    // A table that no generated trigger body inserts into, such as the second
    // table of a mutual reference, is created again even while a trigger
    // exists.
    assert!(recreated(AvoidedGaps::all(), false) > 0);
}

/// The number of foreign keys of `create` to its own table, through a
/// parent key that is not the rowid, with a child column whose type
/// differs from its parent column.
fn cross_typed_self_references(create: &CreateTableStmt) -> usize {
    let column = |name: &str| create.columns.iter().find(|c| c.name == name);
    let primary_key: Vec<String> = create
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.clone())
        .chain(
            create
                .constraints
                .iter()
                .flat_map(|constraint| match constraint {
                    TableConstraint::PrimaryKey(columns) => columns.clone(),
                    TableConstraint::Unique(_) | TableConstraint::ForeignKey { .. } => Vec::new(),
                }),
        )
        .collect();
    let column_keys = create.columns.iter().filter_map(|c| {
        c.references
            .as_ref()
            .map(|references| (vec![c.name.clone()], references))
    });
    let constraint_keys = create
        .constraints
        .iter()
        .filter_map(|constraint| match constraint {
            TableConstraint::ForeignKey {
                columns,
                references,
            } => Some((columns.clone(), references)),
            TableConstraint::PrimaryKey(_) | TableConstraint::Unique(_) => None,
        });
    column_keys
        .chain(constraint_keys)
        .filter(|(_, references)| references.parent_table == create.table)
        .filter(|(child_columns, references)| {
            let parent_columns = if references.parent_columns.is_empty() {
                &primary_key
            } else {
                &references.parent_columns
            };
            let rowid = matches!(parent_columns.as_slice(), [name]
                if primary_key == [name.clone()]
                    && column(name).is_some_and(|c| c.data_type == DataType::Integer));
            !rowid
                && child_columns
                    .iter()
                    .zip(parent_columns)
                    .any(|(child, parent)| {
                        column(child).map(|c| c.data_type) != column(parent).map(|c| c.data_type)
                    })
        })
        .count()
}

#[test]
fn no_self_reference_to_a_non_rowid_key_has_other_child_types_while_the_gap_is_avoided() {
    // With no other table, every foreign key references the new table, and
    // the missing `FkShape::CrossType` is built from its own keys.
    let schema = SchemaBuilder::new().build();
    let gap = KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite;
    let cross_typed = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        policy.foreign_key_config.self_reference_probability = 1.0;
        let (statements, count) = generate_all(&schema, policy, gap, generate_create_table);
        let cross_typed: usize = created_tables(&statements)
            .map(cross_typed_self_references)
            .sum();
        (cross_typed, count)
    };
    let (cross_typed_keys, count) = cross_typed(AvoidedGaps::all());
    assert_eq!(cross_typed_keys, 0);
    assert!(count > 0);
    assert!(cross_typed(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_cascade_or_set_null_key_has_a_non_numeric_child_of_a_numeric_parent_while_the_gap_is_avoided()
{
    // `amount` is a numeric key that is not the rowid.
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "parent",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("amount", DataType::Integer).unique(),
            ],
        ))
        .build();
    let gap = KnownGap::KeyActionMissesCountedChildInSqlite;
    let mismatched = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        policy.foreign_key_config.column_constraint_probability = 1.0;
        policy.foreign_key_config.self_reference_probability = 0.0;
        let (statements, count) = generate_all(&schema, policy, gap, generate_create_table);
        let finds_by_old_key = |action: Option<FkAction>| {
            matches!(action, Some(FkAction::Cascade | FkAction::SetNull))
        };
        let mismatched = created_tables(&statements)
            .flat_map(|create| &create.columns)
            .filter(|column| {
                column.references.as_ref().is_some_and(|references| {
                    references.parent_table == "parent"
                        && references.parent_columns == ["amount"]
                        && (finds_by_old_key(references.on_delete)
                            || finds_by_old_key(references.on_update))
                }) && matches!(
                    column.data_type,
                    DataType::Text | DataType::Blob | DataType::Any
                )
            })
            .count();
        (mismatched, count)
    };
    let (mismatched_keys, count) = mismatched(AvoidedGaps::all());
    assert_eq!(mismatched_keys, 0);
    assert!(count > 0);
    let mut all_but_gap = AvoidedGaps::all();
    all_but_gap.remove(gap);
    assert!(mismatched(all_but_gap).0 > 0);
}

#[test]
fn no_foreign_key_references_a_repeated_column_while_the_gap_is_avoided() {
    // The only key of `p` is a unique index that lists `c` twice.
    let schema = SchemaBuilder::new()
        .table(Table::new(
            "p",
            vec![ColumnDef::new("c", DataType::Integer)],
        ))
        .index(Index::new("pi", "p", vec!["c".to_string(), "c".to_string()]).unique())
        .build();
    let repeated_keys = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        policy.foreign_key_config.self_reference_probability = 0.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite,
            generate_create_table,
        );
        let repeated = created_tables(&statements)
            .flat_map(foreign_keys)
            .filter(|references| references.parent_columns == ["c", "c"])
            .count();
        (repeated, count)
    };
    let (repeated, count) = repeated_keys(AvoidedGaps::all());
    assert_eq!(repeated, 0);
    assert!(count > 0);
    assert!(repeated_keys(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_foreign_key_references_a_key_that_a_repeated_index_matches_while_the_gap_is_avoided() {
    // `p` has UNIQUE (a, b) and the unique index `pi (a, a)`, which SQLite
    // uses for a foreign key to `p (a, b)` and then does not compare `b`.
    let schema = SchemaBuilder::new()
        .table(
            Table::new(
                "p",
                vec![
                    ColumnDef::new("a", DataType::Integer),
                    ColumnDef::new("b", DataType::Integer),
                ],
            )
            .with_unique_key(vec!["a".to_string(), "b".to_string()]),
        )
        .index(Index::new("pi", "p", vec!["a".to_string(), "a".to_string()]).unique())
        .build();
    let matched_keys = |avoided| {
        let mut policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        policy.create_table_config.foreign_key_probability = 1.0;
        policy.foreign_key_config.self_reference_probability = 0.0;
        let (statements, count) = generate_all(
            &schema,
            policy,
            KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite,
            generate_create_table,
        );
        let matched = created_tables(&statements)
            .flat_map(foreign_keys)
            .filter(|references| references.parent_columns == ["a", "b"])
            .count();
        (matched, count)
    };
    let (matched, count) = matched_keys(AvoidedGaps::all());
    assert_eq!(matched, 0);
    assert!(count > 0);
    assert!(matched_keys(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_index_drop_leaves_a_permuted_parent_key_while_the_gap_is_avoided() {
    // `c` references `p (b, a)`, which only the index `p_ba` has in that
    // order. The UNIQUE constraint `(a, b)` stays after a drop of `p_ba`.
    let schema = SchemaBuilder::new()
        .table(
            Table::new(
                "p",
                vec![
                    ColumnDef::new("a", DataType::Integer),
                    ColumnDef::new("b", DataType::Integer),
                ],
            )
            .with_unique_key(vec!["a".to_string(), "b".to_string()]),
        )
        .table(
            Table::new(
                "c",
                vec![
                    ColumnDef::new("x", DataType::Integer),
                    ColumnDef::new("y", DataType::Integer),
                ],
            )
            .with_foreign_key(ForeignKey {
                columns: vec!["x".to_string(), "y".to_string()],
                parent_database: None,
                parent_table: "p".to_string(),
                parent_columns: vec!["b".to_string(), "a".to_string()],
                on_delete: FkAction::NoAction,
                on_update: FkAction::NoAction,
                deferred: false,
            }),
        )
        .index(Index::new("p_ba", "p", vec!["b".to_string(), "a".to_string()]).unique())
        .index(Index::new("c_x", "c", vec!["x".to_string()]))
        .build();

    for (dialect, gap) in [
        (Dialect::Sqlite, KnownGap::PermutedParentKeyIsMismatch),
        (
            Dialect::Postgres,
            KnownGap::TursopgRefusesDropOfLastKeyOrderIndex,
        ),
    ] {
        let dropped = |avoided| {
            let (statements, count) = generate_all(
                &schema,
                Policy {
                    avoided_gaps: avoided,
                    ..Policy::default().with_dialect(dialect).with_foreign_keys()
                },
                gap,
                sql_gen::generate::stmt::generate_drop_index,
            );
            let dropped = statements
                .iter()
                .filter(|stmt| matches!(stmt, Stmt::DropIndex(drop) if drop.name == "p_ba"))
                .count();

            (dropped, count)
        };
        let (dropped_permuted_key, count) = dropped(AvoidedGaps::all());
        assert_eq!(dropped_permuted_key, 0, "{gap:?}");
        assert!(count > 0, "{gap:?}");
        assert!(dropped(AvoidedGaps::none()).0 > 0, "{gap:?}");
    }
}

/// A table `p (a, b)` with the given unique keys, and a child whose
/// foreign key references `p (parent_columns)`.
fn referenced_pair(unique_keys: &[[&str; 2]], parent_columns: [&str; 2]) -> Schema {
    let mut parent = Table::new(
        "p",
        vec![
            ColumnDef::new("a", DataType::Integer),
            ColumnDef::new("b", DataType::Integer),
        ],
    );
    for key in unique_keys {
        parent = parent.with_unique_key(key.map(str::to_string).to_vec());
    }
    let child = Table::new(
        "c",
        vec![
            ColumnDef::new("x", DataType::Integer),
            ColumnDef::new("y", DataType::Integer),
        ],
    )
    .with_foreign_key(ForeignKey {
        columns: vec!["x".to_string(), "y".to_string()],
        parent_database: None,
        parent_table: "p".to_string(),
        parent_columns: parent_columns.map(str::to_string).to_vec(),
        on_delete: FkAction::NoAction,
        on_update: FkAction::NoAction,
        deferred: false,
    });
    SchemaBuilder::new().table(parent).table(child).build()
}

/// The columns of every unique index on `p` that CREATE INDEX generates
/// for every seed, with the number of changes that avoiding `gap` made.
fn unique_indexes_on_p(
    schema: &Schema,
    avoided: AvoidedGaps,
    gap: KnownGap,
) -> (Vec<Vec<String>>, usize) {
    let policy = Policy {
        avoided_gaps: avoided,
        ..Policy::default().with_foreign_keys()
    };
    let (statements, count) = generate_all(schema, policy, gap, generate_create_index);
    let columns = statements
        .into_iter()
        .filter_map(|stmt| match stmt {
            Stmt::CreateIndex(index) if index.unique && index.table == "p" => Some(index.columns),
            _ => None,
        })
        .collect();
    (columns, count)
}

#[test]
fn no_unique_index_repeats_a_parent_key_column_while_the_gap_is_avoided() {
    let schema = referenced_pair(&[["a", "b"]], ["a", "b"]);
    let gap = KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite;
    let repeated = |avoided| {
        let (indexes, count) = unique_indexes_on_p(&schema, avoided, gap);
        let repeated = indexes
            .iter()
            .filter(|columns| columns.len() == 2 && columns[0] == columns[1])
            .count();
        (repeated, count)
    };
    let (repeated_indexes, count) = repeated(AvoidedGaps::all());
    assert_eq!(repeated_indexes, 0);
    assert!(count > 0);
    assert!(repeated(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_unique_index_only_permutes_a_parent_key_while_the_gap_is_avoided() {
    // `c` references `p (b, a)`, and no key of `p` has those columns.
    let schema = referenced_pair(&[], ["b", "a"]);
    let gap = KnownGap::PermutedParentKeyIsMismatch;
    let permuted = |avoided| {
        let (indexes, count) = unique_indexes_on_p(&schema, avoided, gap);
        let permuted = indexes
            .iter()
            .filter(|columns| *columns == &["a", "b"])
            .count();
        (permuted, count)
    };
    let (permuted_indexes, count) = permuted(AvoidedGaps::all());
    assert_eq!(permuted_indexes, 0);
    assert!(count > 0);
    assert!(permuted(AvoidedGaps::none()).0 > 0);
}

#[test]
fn no_referenced_table_with_a_missing_parent_is_dropped_while_the_gap_is_avoided() {
    // `orphan` references itself and `gone`, which does not exist. The
    // self-reference makes SQLite delete the rows of `orphan` before it drops
    // the table.
    let key = |column: &str, parent_table: &str, parent_column: &str| ForeignKey {
        columns: vec![column.to_string()],
        parent_database: None,
        parent_table: parent_table.to_string(),
        parent_columns: vec![parent_column.to_string()],
        on_delete: FkAction::NoAction,
        on_update: FkAction::NoAction,
        deferred: false,
    };
    let orphan = Table::new(
        "orphan",
        vec![
            ColumnDef::new("id", DataType::Integer).primary_key(),
            ColumnDef::new("x", DataType::Integer),
            ColumnDef::new("r", DataType::Integer),
        ],
    )
    .with_foreign_key(key("x", "gone", "id"))
    .with_foreign_key(key("r", "orphan", "id"));
    let other = Table::new("other", vec![ColumnDef::new("y", DataType::Integer)]);
    let gap = KnownGap::DropTableUndercountsMissingParentInSqlite;
    let dropped = |schema: &Schema, avoided| {
        let policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_foreign_keys()
        };
        let (statements, count) = generate_all(schema, policy, gap, generate_drop_table);
        let tables: Vec<String> = statements
            .into_iter()
            .map(|stmt| match stmt {
                Stmt::DropTable(drop) => drop.table,
                other => panic!("DROP TABLE expected, got {other}"),
            })
            .collect();
        (tables, count)
    };

    let both = SchemaBuilder::new()
        .table(orphan.clone())
        .table(other)
        .build();
    let (tables, count) = dropped(&both, AvoidedGaps::all());
    assert!(tables.iter().all(|table| table == "other"));
    assert!(count > 0);
    let (tables, _) = dropped(&both, AvoidedGaps::none());
    assert!(tables.iter().any(|table| table == "orphan"));

    // With no table to drop, the generator still writes a DROP TABLE, and it
    // names no existing table.
    let only_orphan = SchemaBuilder::new().table(orphan).build();
    let (tables, _) = dropped(&only_orphan, AvoidedGaps::all());
    assert!(tables.iter().all(|table| table != "orphan"));
}

#[test]
fn no_rollback_to_a_deferring_savepoint_while_the_pragma_is_off_while_the_gap_is_avoided() {
    let weights = StmtWeights {
        select: 0,
        begin: 2,
        commit: 1,
        rollback: 4,
        savepoint: 4,
        release: 1,
        pragma_defer_foreign_keys: 4,
        ..StmtWeights::select_only()
    };
    let gap = KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite;
    // Returns the number of ROLLBACK TO statements that show the gap, and
    // the number of changes that avoiding it made. Like the generator, the
    // model turns the pragma off only at the end of a transaction.
    let run = |avoided| {
        let policy = Policy {
            avoided_gaps: avoided,
            ..Policy::default().with_stmt_weights(weights.clone())
        };
        let generator: SqlGen<Full> = SqlGen::new(parent_and_child(), policy);
        let mut ctx = Context::new_with_seed(11);
        let mut defers = false;
        let mut open = false;
        let mut opened_by_savepoint = false;
        // Name, and whether the pragma was ON when the savepoint started.
        let mut savepoints: Vec<(String, bool)> = Vec::new();
        let mut shows_gap = 0;
        for _ in 0..3000 {
            let stmt =
                generate_statement(&generator, &mut ctx).expect("the statement is generated");
            match &stmt {
                Stmt::PragmaDeferForeignKeys(Some(on)) => defers = *on,
                Stmt::Begin => open = true,
                Stmt::Commit | Stmt::Rollback(None) => {
                    open = false;
                    opened_by_savepoint = false;
                    defers = false;
                    savepoints.clear();
                }
                Stmt::Rollback(Some(name)) => {
                    let position = savepoints.iter().rposition(|(s, _)| s == name).unwrap();
                    if savepoints[position].1 && !defers {
                        shows_gap += 1;
                    }
                    savepoints.truncate(position + 1);
                }
                Stmt::Savepoint(name) => {
                    if !open {
                        open = true;
                        opened_by_savepoint = true;
                    }
                    savepoints.push((name.clone(), defers));
                }
                Stmt::Release(name) => {
                    let position = savepoints.iter().rposition(|(s, _)| s == name).unwrap();
                    savepoints.truncate(position);
                    if savepoints.is_empty() && opened_by_savepoint {
                        open = false;
                        opened_by_savepoint = false;
                        defers = false;
                    }
                }
                _ => {}
            }
        }
        (shows_gap, ctx.avoided_gap_count(gap))
    };

    // Avoiding RemovedForgottenOrphanUndercountsInSqlite keeps PRAGMA
    // defer_foreign_keys=OFF out of transactions, and with it the state that
    // this gap needs, so both runs write that PRAGMA.
    let mut avoided_gaps = AvoidedGaps::all();
    avoided_gaps.remove(KnownGap::RemovedForgottenOrphanUndercountsInSqlite);
    let (shows_gap, avoided) = run(avoided_gaps.clone());
    assert_eq!(shows_gap, 0);
    assert!(avoided > 0);
    // With every other gap still avoided, the run draws the same random
    // numbers up to the first ROLLBACK TO that the gap changes.
    avoided_gaps.remove(gap);
    assert!(run(avoided_gaps).0 > 0);
}

#[test]
fn no_rollback_to_a_savepoint_started_after_a_failed_commit_while_the_gap_is_avoided() {
    // A COMMIT that fails on deferred violations leaves the transaction open
    // with PRAGMA defer_foreign_keys ON. A savepoint that starts then saves
    // the count, so after the pragma goes OFF, ROLLBACK TO it shows the gap.
    let weights = StmtWeights {
        select: 0,
        rollback: 1,
        ..StmtWeights::select_only()
    };
    let generator: SqlGen<Full> = SqlGen::new(
        parent_and_child(),
        Policy::default().with_stmt_weights(weights),
    );
    let mut rollbacks = 0;
    for seed in SEEDS {
        let mut ctx = Context::new_with_seed(seed);
        let transaction = ctx.transaction_mut();
        transaction.apply(&Stmt::Begin);
        transaction.apply(&Stmt::PragmaDeferForeignKeys(Some(true)));
        transaction.apply(&Stmt::Commit);
        // The COMMIT failed, so the engines still have the transaction.
        transaction.set_open(true);
        let savepoint = transaction.new_savepoint_name();
        transaction.apply(&Stmt::Savepoint(savepoint));
        transaction.apply(&Stmt::PragmaDeferForeignKeys(Some(false)));
        let stmt = generate_statement(&generator, &mut ctx).expect("the statement is generated");
        assert!(matches!(stmt, Stmt::Rollback(None)), "got {stmt}");
        rollbacks +=
            ctx.avoided_gap_count(KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite);
    }
    assert!(rollbacks > 0);
}

#[test]
fn foreign_key_list_reads_no_upper_case_parent_column_while_the_gap_is_avoided() {
    let child = |name: &str, parent_column: &str| {
        Table::new(name, vec![ColumnDef::new("x", DataType::Integer)]).with_foreign_key(
            ForeignKey {
                columns: vec!["x".to_string()],
                parent_database: None,
                parent_table: "p".to_string(),
                parent_columns: vec![parent_column.to_string()],
                on_delete: FkAction::NoAction,
                on_update: FkAction::NoAction,
                deferred: false,
            },
        )
    };
    let policy = |avoided| Policy {
        avoided_gaps: avoided,
        stmt_weights: StmtWeights {
            pragma_foreign_key_list: 1,
            select: 1,
            ..StmtWeights::select_only()
        },
        ..Policy::default()
    };
    let gap = KnownGap::ForeignKeyLosesParentColumnCase;
    // Returns how many PRAGMA statements read the table `upper`, how many
    // read another table, and how often the gap was avoided.
    let reads = |schema: &Schema, avoided| {
        let (statements, count) = generate_all(schema, policy(avoided), gap, generate_statement);
        let (upper, others): (Vec<_>, Vec<_>) = statements
            .iter()
            .filter_map(|stmt| match stmt {
                Stmt::PragmaForeignKeyList(pragma) => Some(pragma.table.as_str()),
                _ => None,
            })
            .partition(|table| *table == "upper");
        (upper.len(), others.len(), count)
    };

    let both = SchemaBuilder::new()
        .table(child("upper", "Id"))
        .table(child("lower", "id"))
        .build();
    let (upper, others, avoided) = reads(&both, AvoidedGaps::all());
    assert_eq!(upper, 0);
    assert!(others > 0);
    assert!(avoided > 0);
    let (upper, _, avoided) = reads(&both, AvoidedGaps::none());
    assert!(upper > 0);
    assert_eq!(avoided, 0);

    // With no other table, the generator writes another statement.
    let only_upper = SchemaBuilder::new().table(child("upper", "Id")).build();
    assert_eq!(reads(&only_upper, AvoidedGaps::all()).0, 0);
}
