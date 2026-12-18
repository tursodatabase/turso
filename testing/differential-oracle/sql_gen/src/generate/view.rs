//! Views: CREATE VIEW and DROP VIEW.
//!
//! A view that the generator creates is deterministic: its query reads one
//! table or view, or a join of two, with column references and simple
//! expressions, and sometimes a WHERE clause. Every column of the view has a
//! name that is a plain identifier, so that later statements can name it.

use std::collections::{HashMap, HashSet};

use crate::SqlGen;
use crate::ast::{
    BinOp, CreateViewStmt, DropViewStmt, Expr, FromClause, FromSource, JoinClause, JoinConstraint,
    JoinType, Literal, SelectColumn, SelectStmt, Stmt,
};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::error::GenError;
use crate::generate::literal::generate_literal;
use crate::generate::typed::stored_literal_table_key;
use crate::policy::Policy;
use crate::schema::{ColumnDef, DataType, Schema, Table, View};

/// Generate a CREATE VIEW statement.
pub(super) fn generate_create_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let policy = generator.policy();
    let config = &policy.view_config;
    let schema = generator.schema();
    ctx.require_prepare_agreement();

    // A view of the main database reads the main database. A TEMP view also
    // reads the temp database, and a view of `aux` reads `aux`.
    let mut database = ctx
        .gen_bool_with_prob(config.temporary_probability)
        .then_some("temp");
    let mut relations = view_sources(schema, database);
    for fallback in [Some("temp"), Some("aux")] {
        if relations.is_empty() {
            database = fallback;
            relations = view_sources(schema, database);
        }
    }
    let temporary = database == Some("temp");
    let name = ctx.gen_unique_name("view", &schema.object_names());
    let name = match database {
        Some("aux") => format!("aux.{name}"),
        _ => name,
    };
    if relations.is_empty() {
        return Ok(constant_view(generator, ctx, name, temporary));
    }
    let (tables, views): (Vec<&Table>, Vec<&Table>) =
        relations.iter().partition(|t| !schema.is_view(t));
    let pick = |ctx: &mut Context| -> Table {
        let from_view = !views.is_empty()
            && (tables.is_empty() || ctx.gen_bool_with_prob(config.view_source_probability));
        let pool = if from_view { &views } else { &tables };
        (*ctx.choose(pool).expect("the pool is not empty")).clone()
    };
    let first = pick(ctx);
    let second = ctx
        .gen_bool_with_prob(config.join_probability)
        .then(|| pick(ctx));

    // With a join, every column is qualified with the alias of its source,
    // which also makes a join of a table with itself valid.
    let mut sources = vec![(
        first.clone(),
        second.as_ref().map(|_| SOURCE_ALIASES[0].to_string()),
    )];
    let mut joins = Vec::new();
    if let Some(second) = &second {
        sources.push((second.clone(), Some(SOURCE_ALIASES[1].to_string())));
        let join_type = if ctx.gen_bool_with_prob(0.3) {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let on = join_condition(ctx, &first, second);
        joins.push(JoinClause {
            join_type,
            natural: false,
            table: second.name.clone(),
            alias: Some(SOURCE_ALIASES[1].to_string()),
            constraint: Some(JoinConstraint::On(on)),
            closed_groups: Vec::new(),
        });
    }

    let items = view_items(ctx, policy, &sources);
    let column_list = ctx.gen_bool_with_prob(config.column_list_probability);
    let mut used_names = HashSet::new();
    let mut columns = Vec::with_capacity(items.len());
    let mut select_columns = Vec::with_capacity(items.len());
    for item in items {
        let bare_name = match &item {
            Expr::ColumnRef(column) => Some(column.column.clone()),
            _ => None,
        };
        // A bare column keeps its name unless another column has it. An
        // expression always gets a name: SQLite names it by its text, which
        // is not a plain identifier.
        let keep_name = bare_name
            .as_ref()
            .filter(|name| !used_names.contains(*name) && !ctx.gen_bool_with_prob(0.2));
        let name = match keep_name {
            Some(name) => name.clone(),
            None => ctx.gen_unique_name("vcol", &used_names),
        };
        used_names.insert(name.clone());
        let alias = (!column_list && keep_name.is_none()).then(|| name.clone());
        columns.push(name);
        select_columns.push(SelectColumn { expr: item, alias });
    }

    let where_clause = ctx
        .gen_bool_with_prob(config.where_probability)
        .then(|| view_filter(ctx, policy, &sources));

    let select = SelectStmt {
        with_clause: None,
        distinct: false,
        columns: select_columns,
        from: Some(FromClause {
            source: FromSource::Table(first.name.clone()),
            alias: sources[0].1.clone(),
        }),
        joins,
        where_clause,
        group_by: None,
        compounds: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    };
    Ok(Stmt::CreateView(CreateViewStmt {
        name,
        temporary,
        if_not_exists: ctx.gen_bool_with_prob(config.if_not_exists_probability),
        columns: if column_list { columns } else { Vec::new() },
        select,
    }))
}

/// The tables and views that a new view of `database` can read: those of
/// the main database for a view of the main database (`None`), also those
/// of the temp database for a TEMP view, and those of `aux` for a view of
/// `aux`. A name that two databases share is left out, so that an
/// unqualified name finds one relation. Each view is a table without keys
/// (`View::as_table`).
fn view_sources(schema: &Schema, database: Option<&str>) -> Vec<Table> {
    let mut name_counts: HashMap<&str, usize> = HashMap::new();
    for name in schema
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .chain(schema.views.iter().map(|v| v.name.as_str()))
    {
        *name_counts.entry(name).or_default() += 1;
    }
    let readable = |name: &str, relation_database: Option<&str>| {
        name_counts.get(name) == Some(&1)
            && match database {
                None => relation_database.is_none(),
                Some("temp") => matches!(relation_database, None | Some("temp")),
                Some(_) => relation_database == database,
            }
    };
    schema
        .tables
        .iter()
        .filter(|t| !t.columns.is_empty() && readable(&t.name, t.database.as_deref()))
        .cloned()
        .chain(
            schema
                .readable_views()
                .filter(|v| readable(&v.name, v.database.as_deref()))
                .map(View::as_table),
        )
        .collect()
}

/// `CREATE VIEW name (c) AS SELECT <literal>`: a view that reads no table,
/// for a schema whose tables no view can read by an unqualified name.
fn constant_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    name: String,
    temporary: bool,
) -> Stmt {
    let types = [DataType::Integer, DataType::Text, DataType::Real];
    let data_type = *ctx.choose(&types).expect("not empty");
    let lit = generate_literal(ctx, data_type, generator.policy());
    let value = Expr::literal(ctx, lit);
    let column = ctx.gen_unique_name("vcol", &HashSet::new());
    Stmt::CreateView(CreateViewStmt {
        name,
        temporary,
        if_not_exists: false,
        columns: vec![column],
        select: SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: value,
                alias: None,
            }],
            from: None,
            joins: Vec::new(),
            where_clause: None,
            group_by: None,
            compounds: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        },
    })
}

/// The aliases of the two sources of a view that reads a join.
const SOURCE_ALIASES: [&str; 2] = ["s0", "s1"];

/// `s0.a = s1.b`: a column of `first` equal to a column of `second`, of the
/// same type when they have one. Half of the time `b` is the primary key of
/// `second`, so that each row of `first` finds at most one row.
fn join_condition(ctx: &mut Context, first: &Table, second: &Table) -> Expr {
    let right = match second.columns.iter().find(|c| c.primary_key) {
        Some(key) if ctx.gen_bool() => key.clone(),
        _ => ctx
            .choose(&second.columns)
            .expect("a view source has columns")
            .clone(),
    };
    let same_type: Vec<&ColumnDef> = first
        .columns
        .iter()
        .filter(|c| c.data_type == right.data_type)
        .collect();
    let left = match ctx.choose(&same_type) {
        Some(column) => (*column).clone(),
        None => ctx
            .choose(&first.columns)
            .expect("a view source has columns")
            .clone(),
    };
    let left = Expr::column_ref(ctx, Some(SOURCE_ALIASES[0].to_string()), left.name);
    let right = Expr::column_ref(ctx, Some(SOURCE_ALIASES[1].to_string()), right.name);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// The result columns of a new view over `sources`: usually first the key
/// of the first source, so that a trigger of the view can find the row of
/// the source that a row of the view shows, then other columns, some of
/// them in an expression.
fn view_items(
    ctx: &mut Context,
    policy: &Policy,
    sources: &[(Table, Option<String>)],
) -> Vec<Expr> {
    let config = &policy.view_config;
    let mut items = Vec::new();
    let mut chosen: HashSet<(usize, String)> = HashSet::new();
    let (first, first_alias) = &sources[0];
    if ctx.gen_bool_with_prob(config.key_column_probability) {
        let key = first
            .columns
            .iter()
            .find(|c| c.primary_key)
            .unwrap_or(&first.columns[0]);
        chosen.insert((0, key.name.clone()));
        items.push(Expr::column_ref(ctx, first_alias.clone(), key.name.clone()));
    }
    let count = ctx.gen_range_inclusive(1, config.max_columns.max(1));
    for _ in 0..count {
        let source = ctx.gen_range(sources.len());
        let (table, alias) = &sources[source];
        let column = ctx
            .choose(&table.columns)
            .expect("a view source has columns")
            .clone();
        let column_ref = Expr::column_ref(ctx, alias.clone(), column.name.clone());
        if ctx.gen_bool_with_prob(config.expression_column_probability) {
            items.push(column_expression(ctx, column_ref, column.data_type));
        } else if chosen.insert((source, column.name.clone())) {
            items.push(column_ref);
        }
    }
    items
}

/// A deterministic expression of the column `column_ref` of type
/// `data_type`.
fn column_expression(ctx: &mut Context, column_ref: Expr, data_type: DataType) -> Expr {
    match data_type {
        DataType::Integer | DataType::Real | DataType::Numeric => match ctx.gen_range(4) {
            0 => {
                let one = Expr::literal(ctx, Literal::Integer(1));
                Expr::binary_op(ctx, column_ref, BinOp::Add, one)
            }
            1 => {
                let two = Expr::literal(ctx, Literal::Integer(2));
                Expr::binary_op(ctx, column_ref, BinOp::Mul, two)
            }
            2 => Expr::function_call(ctx, "ABS".to_string(), vec![column_ref]),
            _ => {
                let zero = Expr::literal(ctx, Literal::Integer(0));
                Expr::function_call(ctx, "COALESCE".to_string(), vec![column_ref, zero])
            }
        },
        DataType::Text => match ctx.gen_range(3) {
            0 => {
                let suffix = Expr::literal(ctx, Literal::Text("x".to_string()));
                Expr::binary_op(ctx, column_ref, BinOp::Concat, suffix)
            }
            1 => Expr::function_call(ctx, "UPPER".to_string(), vec![column_ref]),
            _ => Expr::function_call(ctx, "LENGTH".to_string(), vec![column_ref]),
        },
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::Boolean
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => match ctx.gen_range(2) {
            0 => Expr::function_call(ctx, "TYPEOF".to_string(), vec![column_ref]),
            _ => Expr::function_call(ctx, "QUOTE".to_string(), vec![column_ref]),
        },
    }
}

/// The WHERE clause of a new view: a test of one column of a source.
fn view_filter(ctx: &mut Context, policy: &Policy, sources: &[(Table, Option<String>)]) -> Expr {
    let (table, alias) = &sources[ctx.gen_range(sources.len())];
    let columns: Vec<ColumnDef> = table.filterable_columns().cloned().collect();
    let Some(column) = ctx.choose(&columns).cloned() else {
        let column = table.columns[0].name.clone();
        let column_ref = Expr::column_ref(ctx, alias.clone(), column);
        return Expr::is_null(ctx, column_ref, true);
    };
    let column_ref = Expr::column_ref(ctx, alias.clone(), column.name.clone());
    let table_key = stored_literal_table_key(policy, table);
    value_test(ctx, policy, column_ref, &table_key, &column)
}

/// Generate a DROP VIEW statement: of an existing view, or, when the schema
/// has none, IF EXISTS of a new name.
pub(super) fn generate_drop_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let config = &generator.policy().view_config;
    let schema = generator.schema();
    ctx.require_prepare_agreement();
    let stmt = match ctx.choose(&schema.views) {
        Some(view) => DropViewStmt {
            name: view.qualified_name(),
            if_exists: ctx.gen_bool_with_prob(config.if_exists_probability),
        },
        None => DropViewStmt {
            name: ctx.gen_unique_name("view", &schema.object_names()),
            if_exists: true,
        },
    };
    Ok(Stmt::DropView(stmt))
}

/// A test of `value`, the value of `column` of the table whose stored
/// literals have the key `table_key`: a comparison with a value the column
/// holds or a random one, BETWEEN, or IS [NOT] NULL.
fn value_test(
    ctx: &mut Context,
    policy: &Policy,
    value: Expr,
    table_key: &str,
    column: &ColumnDef,
) -> Expr {
    let literal = |ctx: &mut Context| {
        let lit = ctx
            .choose_stored_literal(table_key, &column.name)
            .filter(|_| ctx.gen_bool())
            .unwrap_or_else(|| generate_literal(ctx, column.data_type, policy));
        Expr::literal(ctx, lit)
    };
    match ctx.gen_range(6) {
        0 => {
            let negated = ctx.gen_bool();
            Expr::is_null(ctx, value, negated)
        }
        1 => {
            let low = literal(ctx);
            let high = literal(ctx);
            Expr::between(ctx, value, low, high, false)
        }
        _ => {
            const OPERATORS: [BinOp; 6] = [
                BinOp::Eq,
                BinOp::Ne,
                BinOp::Lt,
                BinOp::Le,
                BinOp::Gt,
                BinOp::Ge,
            ];
            let op = OPERATORS[ctx.gen_range(OPERATORS.len())];
            let rhs = literal(ctx);
            Expr::binary_op(ctx, value, op, rhs)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::policy::Policy;
    use crate::schema::SchemaBuilder;

    fn tables() -> SchemaBuilder {
        SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("a", DataType::Integer),
                    ColumnDef::new("b", DataType::Text),
                    ColumnDef::new("c", DataType::Blob),
                ],
            ))
            .table(Table::new(
                "u",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("t_id", DataType::Integer),
                    ColumnDef::new("d", DataType::Real),
                ],
            ))
    }

    /// `v (id, a, b) AS SELECT id, a, b FROM t`.
    fn view_v() -> View {
        View::new(
            "v",
            vec![
                ColumnDef::new("id", DataType::Integer),
                ColumnDef::new("a", DataType::Integer),
                ColumnDef::new("b", DataType::Text),
            ],
        )
        .with_sources(
            vec!["t".to_string()],
            ["id", "a", "b"]
                .iter()
                .map(|c| Some(("t".to_string(), c.to_string())))
                .collect(),
        )
    }

    fn is_identifier(name: &str) -> bool {
        name.chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    }

    #[test]
    fn created_views_read_the_tables_and_name_every_column() {
        let generator: SqlGen<Full> = SqlGen::new(tables().build(), Policy::default());
        let (mut joins, mut filters, mut column_lists) = (0, 0, 0);
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::CreateView(view) = generate_create_view(&generator, &mut ctx).unwrap() else {
                panic!("not a CREATE VIEW");
            };
            assert!(ctx.take_prepare_agreement(), "seed {seed}");
            let select = &view.select;
            let Some(FromClause {
                source: FromSource::Table(first),
                ..
            }) = &select.from
            else {
                panic!("seed {seed}: {view} reads no table");
            };
            assert!(["t", "u"].contains(&first.as_str()), "seed {seed}: {view}");
            assert!(select.joins.len() <= 1, "seed {seed}: {view}");
            for column in &select.columns {
                let named = match (&column.alias, &column.expr) {
                    (Some(alias), _) => is_identifier(alias),
                    (None, Expr::ColumnRef(column)) => is_identifier(&column.column),
                    (None, _) => !view.columns.is_empty(),
                };
                assert!(named, "seed {seed}: {view} has a column without a name");
                if let (false, Expr::ColumnRef(column)) = (select.joins.is_empty(), &column.expr) {
                    assert!(column.table.is_some(), "seed {seed}: {view}");
                }
            }
            if !view.columns.is_empty() {
                assert_eq!(view.columns.len(), select.columns.len(), "seed {seed}");
                assert!(view.columns.iter().all(|c| is_identifier(c)), "{view}");
                column_lists += 1;
            }
            joins += usize::from(!select.joins.is_empty());
            filters += usize::from(select.where_clause.is_some());
        }
        assert!(joins > 30 && filters > 30 && column_lists > 30);
    }

    #[test]
    fn a_main_view_reads_the_main_database_only() {
        let schema = tables()
            .database("temp")
            .table(
                Table::new(
                    "tt",
                    vec![ColumnDef::new("id", DataType::Integer).primary_key()],
                )
                .in_database("temp"),
            )
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let mut temp_reads = 0;
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::CreateView(view) = generate_create_view(&generator, &mut ctx).unwrap() else {
                panic!("not a CREATE VIEW");
            };
            let sql = view.to_string();
            if sql.contains("FROM tt") || sql.contains("JOIN tt") {
                assert!(view.temporary, "seed {seed}: {sql}");
                temp_reads += 1;
            }
        }
        assert!(temp_reads > 0);
    }

    #[test]
    fn drop_view_names_a_view_of_the_schema() {
        let schema = tables().view(view_v().in_database("temp")).build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(1);
        let Stmt::DropView(drop) = generate_drop_view(&generator, &mut ctx).unwrap() else {
            panic!("not a DROP VIEW");
        };
        assert_eq!(drop.name, "temp.v");
        let generator: SqlGen<Full> = SqlGen::new(tables().build(), Policy::default());
        let Stmt::DropView(drop) = generate_drop_view(&generator, &mut ctx).unwrap() else {
            panic!("not a DROP VIEW");
        };
        assert!(drop.if_exists && drop.name.starts_with("view_"), "{drop}");
    }
}
