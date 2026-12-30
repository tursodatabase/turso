//! Edits the stored text of a user table, a PostgreSQL `CREATE TABLE` statement.
//! An `ALTER TABLE` edits the parse tree of that text, and pg_query prints the new text.

use crate::pg_query;
use pg_query::protobuf::{AlterTableType, ConstrType, Constraint, CreateStmt, Node, RangeVar};
use pg_query::NodeEnum;

use crate::policy_condition::for_each_node;
use crate::translator::{bare_table_name, string_value};
use crate::{parse_stored_table, ParseError};

/// The stored table text after an `ALTER TABLE` with one `ADD COLUMN`, `DROP COLUMN`,
/// `ADD CONSTRAINT`, or `ALTER COLUMN` that changes a default or a NOT NULL. New columns and
/// constraints keep the session's spelling.
pub fn alter_stored_table(stored: &str, statement: &str) -> Result<String, ParseError> {
    let mut create = stored_create_table(stored)?;
    let mut parsed = parse_stored_table(statement)?;
    let cmd = match parsed.protobuf.stmts.as_mut_slice() {
        [raw] => match raw.stmt.as_mut().and_then(|stmt| stmt.node.as_mut()) {
            Some(NodeEnum::AlterTableStmt(alter)) => match alter.cmds.as_mut_slice() {
                [Node {
                    node: Some(NodeEnum::AlterTableCmd(cmd)),
                }] => Some(cmd),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    let Some(cmd) = cmd else {
        return Err(ParseError::internal_error(format!(
            "the change of a stored table is not one ALTER TABLE command: {statement}"
        )));
    };
    match AlterTableType::try_from(cmd.subtype) {
        Ok(AlterTableType::AtAddColumn | AlterTableType::AtAddConstraint) => {
            let Some(definition) = cmd.def.take() else {
                return Err(ParseError::internal_error(
                    "ALTER TABLE ADD has no definition",
                ));
            };
            create.table_elts.push(*definition);
        }
        Ok(AlterTableType::AtDropColumn) => {
            let columns = create.table_elts.len();
            // PostgreSQL does not keep if a CHECK was written with a column or
            // after the columns. It drops a CHECK with the one column that the
            // CHECK uses. So a CHECK goes when it uses only the dropped column,
            // also when it was written after the columns or with another column.
            let goes_with_the_column = |constraint: &Constraint| {
                Ok::<_, ParseError>(
                    columns_of_check(constraint)?
                        .is_some_and(|used| used.len() == 1 && used.contains(&cmd.name)),
                )
            };
            let mut kept = Vec::new();
            // The CHECKs that were written with the dropped column and stay.
            let mut moved = Vec::new();
            for mut element in std::mem::take(&mut create.table_elts) {
                let keep = match element.node.as_mut() {
                    Some(NodeEnum::ColumnDef(column)) if column.colname == cmd.name => {
                        for written in std::mem::take(&mut column.constraints) {
                            let Some(NodeEnum::Constraint(constraint)) = written.node.as_ref()
                            else {
                                continue;
                            };
                            if columns_of_check(constraint)?.is_none()
                                || goes_with_the_column(constraint)?
                            {
                                continue;
                            }
                            // PostgreSQL keeps a CHECK that was written with the
                            // dropped column and does not use it, such as
                            // `a int CHECK (b > 0)`. So the CHECK moves after the
                            // columns. It keeps its name: CREATE TABLE writes the
                            // name of each CHECK into the stored text, and only
                            // CREATE TABLE writes a CHECK with a column.
                            if constraint.conname.is_empty() {
                                return Err(ParseError::internal_error(format!(
                                    "the stored text of the table has a CHECK without a \
                                     name in column \"{}\"",
                                    cmd.name
                                )));
                            }
                            moved.push(written);
                        }
                        false
                    }
                    Some(NodeEnum::ColumnDef(column)) => {
                        let mut constraints = Vec::new();
                        for constraint in std::mem::take(&mut column.constraints) {
                            let goes = match constraint.node.as_ref() {
                                Some(NodeEnum::Constraint(constraint)) => {
                                    goes_with_the_column(constraint)?
                                }
                                _ => false,
                            };
                            if !goes {
                                constraints.push(constraint);
                            }
                        }
                        column.constraints = constraints;
                        true
                    }
                    Some(NodeEnum::Constraint(constraint)) => {
                        // PostgreSQL drops a foreign key with one of its columns.
                        let is_key_of_the_column = constraint.contype
                            == ConstrType::ConstrForeign as i32
                            && constraint
                                .fk_attrs
                                .iter()
                                .any(|key| string_value(key) == Some(cmd.name.as_str()));
                        !is_key_of_the_column && !goes_with_the_column(constraint)?
                    }
                    _ => true,
                };
                if keep {
                    kept.push(element);
                }
            }
            if kept.len() == columns {
                return Err(ParseError::internal_error(format!(
                    "the stored text of the table has no column \"{}\"",
                    cmd.name
                )));
            }
            kept.extend(moved);
            create.table_elts = kept;
        }
        Ok(
            subtype @ (AlterTableType::AtColumnDefault
            | AlterTableType::AtSetNotNull
            | AlterTableType::AtDropNotNull),
        ) => {
            let column = create
                .table_elts
                .iter_mut()
                .find_map(|element| match element.node.as_mut() {
                    Some(NodeEnum::ColumnDef(column)) if column.colname == cmd.name => Some(column),
                    _ => None,
                })
                .ok_or_else(|| {
                    ParseError::internal_error(format!(
                        "the stored text of the table has no column \"{}\"",
                        cmd.name
                    ))
                })?;
            // The stored text has the DEFAULT and the NOT NULL as column constraints.
            let contype = match subtype {
                AlterTableType::AtColumnDefault => ConstrType::ConstrDefault,
                _ => ConstrType::ConstrNotnull,
            } as i32;
            column.constraints.retain(|constraint| {
                !matches!(&constraint.node, Some(NodeEnum::Constraint(c)) if c.contype == contype)
            });
            if subtype == AlterTableType::AtSetNotNull || cmd.def.is_some() {
                let constraint = Constraint {
                    contype,
                    raw_expr: cmd.def.take(),
                    location: -1,
                    ..Default::default()
                };
                column.constraints.push(Node {
                    node: Some(NodeEnum::Constraint(Box::new(constraint))),
                });
            }
        }
        _ => {
            return Err(ParseError::not_supported(
                "this ALTER TABLE command for the stored text of a table",
            ))
        }
    }
    print_create_table(create)
}

/// The stored text after the table `from` is renamed to `to`. None when `stored` names
/// neither that table nor a foreign key to it.
pub fn rename_table_in_stored_table(
    stored: &str,
    from: &str,
    to: &str,
) -> Result<Option<String>, ParseError> {
    let mut create = stored_create_table(stored)?;
    let mut changed = false;
    let mut rename = |table: &mut RangeVar| {
        if table.schemaname.is_empty() && table.relname == from {
            table.relname = to.to_string();
            changed = true;
        }
    };
    let is_renamed_table = create
        .relation
        .as_ref()
        .is_some_and(|relation| relation.schemaname.is_empty() && relation.relname == from);
    create.relation.as_mut().map(&mut rename);
    for_each_constraint(&mut create.table_elts, &mut |constraint| {
        constraint.pktable.as_mut().map(&mut rename);
    });
    if is_renamed_table {
        // An expression can qualify a column with the old table name: `t.a`.
        let (from, to) = (bare_table_name(from), bare_table_name(to));
        for_each_column_ref(&mut create, &mut |fields| {
            if let [.., table, _column] = fields {
                rename_it(table, from, to);
            }
        })?;
    }
    changed.then(|| print_create_table(create)).transpose()
}

/// The stored text after column `from` of `table` is renamed to `to`. None when `stored`
/// names neither that column nor a foreign key to it.
pub fn rename_column_in_stored_table(
    stored: &str,
    table: &str,
    from: &str,
    to: &str,
) -> Result<Option<String>, ParseError> {
    let mut create = stored_create_table(stored)?;
    let before = create.clone();
    let names_table =
        |relation: &RangeVar| relation.schemaname.is_empty() && relation.relname == table;
    if create.relation.as_ref().is_some_and(names_table) {
        for element in &mut create.table_elts {
            if let Some(NodeEnum::ColumnDef(column)) = element.node.as_mut() {
                if column.colname == from {
                    column.colname = to.to_string();
                }
            }
        }
        for_each_constraint(&mut create.table_elts, &mut |constraint| {
            let own_columns = constraint
                .keys
                .iter_mut()
                .chain(&mut constraint.including)
                .chain(&mut constraint.fk_attrs)
                .chain(&mut constraint.fk_del_set_cols);
            for column in own_columns {
                rename_it(column, from, to);
            }
        });
        // A qualified column name can only name this table.
        for_each_column_ref(&mut create, &mut |fields| {
            if let Some(column) = fields.last_mut() {
                rename_it(column, from, to);
            }
        })?;
    }
    for_each_constraint(&mut create.table_elts, &mut |constraint| {
        if constraint.pktable.as_ref().is_some_and(names_table) {
            for column in &mut constraint.pk_attrs {
                rename_it(column, from, to);
            }
        }
    });
    (create != before)
        .then(|| print_create_table(create))
        .transpose()
}

/// An unqualified function call in an expression of a table statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnqualifiedCall {
    /// Byte offset of the function name in the statement.
    pub location: usize,
    pub name: String,
    pub args: usize,
}

/// The unqualified function calls in the stored expressions of a CREATE TABLE, ALTER TABLE
/// ADD, CREATE INDEX or CREATE POLICY statement.
/// Refuses an expression with a part that the walk does not read, so no call is missed.
pub fn unqualified_calls_of_table_statement(
    statement: &str,
) -> Result<Vec<UnqualifiedCall>, ParseError> {
    let mut parsed = crate::parse(statement)?;
    let node = match parsed.protobuf.stmts.as_mut_slice() {
        [raw] => raw.stmt.as_mut().and_then(|stmt| stmt.node.as_mut()),
        _ => None,
    };
    let mut calls = Vec::new();
    let mut result = Ok(());
    let mut read = |expression: &mut Node, reads_subqueries: bool| {
        let mut has_unread_part = false;
        let walked = for_each_node(expression, &mut |node| match node {
            NodeEnum::FuncCall(call) => {
                has_unread_part |= call.over.is_some();
                if let [name] = call.funcname.as_slice() {
                    calls.push(UnqualifiedCall {
                        location: usize::try_from(call.location)
                            .expect("a function call has the place of its name"),
                        name: string_value(name)
                            .expect("a part of a function name is a string")
                            .to_string(),
                        args: call.args.len(),
                    });
                }
            }
            NodeEnum::SubLink(_) => has_unread_part |= !reads_subqueries,
            NodeEnum::SelectStmt(select) => {
                has_unread_part |= !select.from_clause.is_empty()
                    || select.with_clause.is_some()
                    || !select.window_clause.is_empty();
            }
            _ => {}
        });
        let walked = walked.and_then(|()| match has_unread_part {
            true => Err(ParseError::not_supported(
                "this expression in a stored definition",
            )),
            false => Ok(()),
        });
        if result.is_ok() {
            result = walked;
        }
    };
    match node {
        Some(NodeEnum::CreateStmt(create)) => {
            for_each_constraint(&mut create.table_elts, &mut |constraint| {
                if let Some(expression) = constraint.raw_expr.as_deref_mut() {
                    read(expression, false);
                }
            });
        }
        Some(NodeEnum::AlterTableStmt(alter)) => {
            let mut definitions = Vec::new();
            for cmd in &mut alter.cmds {
                let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut() else {
                    continue;
                };
                let sets_default = cmd.subtype == AlterTableType::AtColumnDefault as i32;
                match cmd.def.as_deref_mut() {
                    // The definition of SET DEFAULT is the expression itself.
                    Some(expression) if sets_default => read(expression, false),
                    Some(definition) => definitions.push(definition),
                    None => {}
                }
            }
            for_each_constraint(definitions, &mut |constraint| {
                if let Some(expression) = constraint.raw_expr.as_deref_mut() {
                    read(expression, false);
                }
            });
        }
        Some(NodeEnum::IndexStmt(index)) => {
            for key in &mut index.index_params {
                if let Some(NodeEnum::IndexElem(key)) = key.node.as_mut() {
                    if let Some(expression) = key.expr.as_deref_mut() {
                        read(expression, false);
                    }
                }
            }
            if let Some(predicate) = index.where_clause.as_deref_mut() {
                read(predicate, false);
            }
        }
        Some(NodeEnum::CreatePolicyStmt(policy)) => {
            for condition in [&mut policy.qual, &mut policy.with_check] {
                if let Some(condition) = condition.as_deref_mut() {
                    read(condition, true);
                }
            }
        }
        _ => {}
    }
    result.map(|()| calls)
}

/// Parses the stored text of a table as its `CREATE TABLE` statement.
fn stored_create_table(stored: &str) -> Result<CreateStmt, ParseError> {
    let mut parsed = parse_stored_table(stored)?;
    match parsed.protobuf.stmts.as_mut_slice() {
        [raw] => match raw.stmt.take().and_then(|stmt| stmt.node) {
            Some(NodeEnum::CreateStmt(create)) => Some(create),
            _ => None,
        },
        _ => None,
    }
    .ok_or_else(|| {
        ParseError::internal_error(format!(
            "the stored text of a table is not one CREATE TABLE statement: {stored}"
        ))
    })
}

/// Removes each UNIQUE constraint with exactly the PRIMARY KEY columns, as PostgreSQL does.
/// Returns whether it removed one. Call it only on a statement, never on stored text: there
/// such a constraint came from ALTER TABLE and is a separate constraint.
pub(crate) fn merge_unique_with_primary_key(create: &mut CreateStmt) -> bool {
    let is = |constraint: &pg_query::protobuf::Constraint, contype: ConstrType| {
        constraint.contype == contype as i32
    };
    let columns_of = |constraint: &pg_query::protobuf::Constraint| -> Vec<String> {
        constraint
            .keys
            .iter()
            .filter_map(|key| string_value(key).map(str::to_string))
            .collect()
    };
    // A column constraint has no column list: its column is the key.
    let mut key: Option<Vec<String>> = None;
    for element in &create.table_elts {
        match element.node.as_ref() {
            Some(NodeEnum::Constraint(constraint)) if is(constraint, ConstrType::ConstrPrimary) => {
                key = Some(columns_of(constraint));
            }
            Some(NodeEnum::ColumnDef(column)) => {
                let is_key = column.constraints.iter().any(|constraint| {
                    matches!(constraint.node.as_ref(), Some(NodeEnum::Constraint(constraint))
                        if is(constraint, ConstrType::ConstrPrimary))
                });
                if is_key {
                    key = Some(vec![column.colname.clone()]);
                }
            }
            _ => {}
        }
    }
    let Some(key) = key else {
        return false;
    };
    // PostgreSQL merges only equal indexes: no INCLUDE, not deferrable, NULLs distinct.
    let has_the_index_of_the_key = |constraint: &pg_query::protobuf::Constraint| {
        is(constraint, ConstrType::ConstrUnique)
            && constraint.including.is_empty()
            && !constraint.nulls_not_distinct
            && !constraint.deferrable
            && !constraint.initdeferred
    };
    let mut removed = false;
    let mut name = String::new();
    let mut take = |constraint: &pg_query::protobuf::Constraint| {
        removed = true;
        if name.is_empty() {
            name.clone_from(&constraint.conname);
        }
    };
    create
        .table_elts
        .retain_mut(|element| match element.node.as_mut() {
            Some(NodeEnum::Constraint(constraint))
                if has_the_index_of_the_key(constraint) && columns_of(constraint) == key =>
            {
                take(constraint);
                false
            }
            Some(NodeEnum::ColumnDef(column)) if key.as_slice() == [column.colname.clone()] => {
                // DEFERRABLE and INITIALLY DEFERRED are nodes after their constraint, and
                // keep it. NOT DEFERRABLE and INITIALLY IMMEDIATE change nothing and go with it.
                let attribute = |node: Option<&Node>| match node.and_then(|node| node.node.as_ref())
                {
                    Some(NodeEnum::Constraint(constraint)) => {
                        ConstrType::try_from(constraint.contype).ok()
                    }
                    _ => None,
                };
                let mut position = 0;
                while position < column.constraints.len() {
                    let unique = matches!(column.constraints[position].node.as_ref(),
                    Some(NodeEnum::Constraint(constraint)) if has_the_index_of_the_key(constraint));
                    let mut end = position + 1;
                    while matches!(
                        attribute(column.constraints.get(end)),
                        Some(ConstrType::ConstrAttrNotDeferrable | ConstrType::ConstrAttrImmediate)
                    ) {
                        end += 1;
                    }
                    let deferrable = matches!(
                        attribute(column.constraints.get(end)),
                        Some(ConstrType::ConstrAttrDeferrable | ConstrType::ConstrAttrDeferred)
                    );
                    if !unique || deferrable {
                        position += 1;
                        continue;
                    }
                    if let Some(NodeEnum::Constraint(constraint)) =
                        column.constraints[position].node.as_ref()
                    {
                        take(constraint);
                    }
                    column.constraints.drain(position..end);
                }
                true
            }
            _ => true,
        });
    if name.is_empty() {
        return removed;
    }
    for_each_constraint(&mut create.table_elts, &mut |constraint| {
        if is(constraint, ConstrType::ConstrPrimary) && constraint.conname.is_empty() {
            constraint.conname.clone_from(&name);
        }
    });
    removed
}

/// The names of the columns that the condition of `constraint` uses, None when it is
/// not a CHECK. Refuses an unknown node, because it can have a column in it.
pub(crate) fn columns_of_check(
    constraint: &Constraint,
) -> Result<Option<std::collections::BTreeSet<String>>, ParseError> {
    if constraint.contype != ConstrType::ConstrCheck as i32 {
        return Ok(None);
    }
    let mut columns = std::collections::BTreeSet::new();
    // The walk needs a tree that it can change.
    if let Some(mut condition) = constraint.raw_expr.clone() {
        for_each_node(&mut condition, &mut |node| {
            if let NodeEnum::ColumnRef(column) = node {
                // The last part is the column: a CHECK can write `t.a` for `a`.
                if let Some(name) = column.fields.last().and_then(string_value) {
                    columns.insert(name.to_string());
                }
            }
        })?;
    }
    Ok(Some(columns))
}

pub(crate) fn print_create_table(create: CreateStmt) -> Result<String, ParseError> {
    NodeEnum::CreateStmt(create)
        .deparse(pg_query::DeparseOptions::default())
        .map_err(|error| ParseError::not_supported(format!("this table definition: {error}")))
}

/// Calls `visit` with each table and column constraint of `elements`.
fn for_each_constraint<'a>(
    elements: impl IntoIterator<Item = &'a mut Node>,
    visit: &mut impl FnMut(&mut pg_query::protobuf::Constraint),
) {
    for element in elements {
        match element.node.as_mut() {
            Some(NodeEnum::Constraint(constraint)) => visit(constraint),
            Some(NodeEnum::ColumnDef(column)) => {
                for constraint in &mut column.constraints {
                    if let Some(NodeEnum::Constraint(constraint)) = constraint.node.as_mut() {
                        visit(constraint);
                    }
                }
            }
            _ => {}
        }
    }
}

/// Calls `visit` with the name parts of each column ref in a default, CHECK or generated
/// expression. Refuses an unknown node, because a name in it would not be renamed.
fn for_each_column_ref(
    create: &mut CreateStmt,
    visit: &mut impl FnMut(&mut [Node]),
) -> Result<(), ParseError> {
    let mut result = Ok(());
    for_each_constraint(&mut create.table_elts, &mut |constraint| {
        let expressions = constraint
            .raw_expr
            .as_deref_mut()
            .into_iter()
            .chain(constraint.where_clause.as_deref_mut());
        for expression in expressions {
            let walked = for_each_node(expression, &mut |node| {
                if let NodeEnum::ColumnRef(column) = node {
                    visit(&mut column.fields);
                }
            });
            if result.is_ok() {
                result = walked;
            }
        }
    });
    result
}

/// Renames the string node `node` to `to` if it is `from`.
pub(crate) fn rename_it(node: &mut Node, from: &str, to: &str) {
    if let Some(NodeEnum::String(string)) = node.node.as_mut() {
        if string.sval == from {
            string.sval = to.to_string();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "__turso_ns2200_t";

    /// The text that the schema stores for `sql`, which creates `t`.
    fn stored(sql: &str) -> String {
        crate::name_create_table(sql, T).unwrap()
    }

    #[test]
    fn stored_text_has_no_unique_constraint_on_the_columns_of_the_key() {
        // The key takes the name of the first constraint that has one.
        assert_eq!(
            stored("CREATE TABLE t (id int PRIMARY KEY UNIQUE)"),
            format!("CREATE TABLE {T} (id int PRIMARY KEY)")
        );
        assert_eq!(
            stored("CREATE TABLE t (a int8 PRIMARY KEY CONSTRAINT uq UNIQUE NOT DEFERRABLE)"),
            format!("CREATE TABLE {T} (a int8 CONSTRAINT uq PRIMARY KEY)")
        );
        assert_eq!(
            stored(
                "CREATE TABLE s.t (a int, b int, UNIQUE (a, b), CONSTRAINT u1 UNIQUE (a, b), \
                 CONSTRAINT u2 UNIQUE (a, b), PRIMARY KEY (a, b), UNIQUE (b, a))"
            ),
            format!(
                "CREATE TABLE {T} (a int, b int, CONSTRAINT u1 PRIMARY KEY (a, b), UNIQUE (b, a))"
            )
        );
        assert_eq!(
            stored("CREATE TABLE t (a int CONSTRAINT pk PRIMARY KEY, CONSTRAINT u UNIQUE (a))"),
            format!("CREATE TABLE {T} (a int CONSTRAINT pk PRIMARY KEY)")
        );
        // A statement with no such constraint keeps its text.
        for sql in [
            "CREATE TABLE t (a int  PRIMARY KEY, b int UNIQUE, UNIQUE (b, a))",
            "CREATE TABLE t (a int UNIQUE, UNIQUE (a))",
            // Each of these indexes differs from the key's index, so the constraint stays.
            "CREATE TABLE t (a int PRIMARY KEY UNIQUE DEFERRABLE)",
            "CREATE TABLE t (a int PRIMARY KEY, UNIQUE (a) DEFERRABLE)",
            "CREATE TABLE t (a int PRIMARY KEY, UNIQUE NULLS NOT DISTINCT (a))",
            "CREATE TABLE t (a int PRIMARY KEY, b int, UNIQUE (a) INCLUDE (b))",
        ] {
            assert_eq!(
                stored(sql),
                sql.replacen(" t ", &format!(" {T} "), 1),
                "{sql}"
            );
        }
    }

    #[test]
    fn stored_text_keeps_a_unique_constraint_that_alter_table_adds_on_the_key() {
        let stored = alter_stored_table(
            &stored("CREATE TABLE t (id int CONSTRAINT t_pkey PRIMARY KEY)"),
            &format!("ALTER TABLE {T} ADD CONSTRAINT t_id_key UNIQUE (id)"),
        )
        .unwrap();
        assert_eq!(
            stored,
            format!(
                "CREATE TABLE {T} (id int CONSTRAINT t_pkey PRIMARY KEY, \
                 CONSTRAINT t_id_key UNIQUE (id))"
            )
        );
        let translate = |translator: crate::translator::PostgreSQLTranslator| {
            let parsed = parse_stored_table(&stored).unwrap();
            let turso_ast::Stmt::CreateTable {
                body: turso_ast::CreateTableBody::ColumnsAndConstraints { constraints, .. },
                ..
            } = translator.translate(&parsed).unwrap()
            else {
                panic!("the stored text is not a CREATE TABLE statement");
            };
            constraints.len()
        };
        // The schema load keeps the constraint. A statement with this text drops it.
        assert_eq!(translate(crate::translator::PostgreSQLTranslator::new()), 1);
        assert_eq!(
            translate(
                crate::translator::PostgreSQLTranslator::new()
                    .with_unique_merged_into_primary_key()
            ),
            0
        );
    }

    #[test]
    fn add_column_and_add_constraint_go_to_the_end_of_the_table() {
        let stored = format!("CREATE TABLE {T} (id int PRIMARY KEY, name text)");
        let stored = alter_stored_table(
            &stored,
            "ALTER TABLE t ADD COLUMN price numeric(10,2) CHECK (price > 0)",
        )
        .unwrap();
        assert_eq!(
            stored,
            format!(
                "CREATE TABLE {T} (id int PRIMARY KEY, name text, \
                 price numeric(10, 2) CHECK (price > 0))"
            )
        );
        let stored = alter_stored_table(
            &stored,
            "ALTER TABLE t ADD CONSTRAINT t_name_key UNIQUE (name)",
        )
        .unwrap();
        assert_eq!(
            stored,
            format!(
                "CREATE TABLE {T} (id int PRIMARY KEY, name text, \
                 price numeric(10, 2) CHECK (price > 0), CONSTRAINT t_name_key UNIQUE (name))"
            )
        );
    }

    #[test]
    fn drop_column_takes_the_column_and_its_foreign_keys() {
        let stored = format!(
            "CREATE TABLE {T} (id int, p int CHECK (p > 0), q int, \
             FOREIGN KEY (p) REFERENCES __turso_ns2200_parent (id), CHECK (q > 0))"
        );
        assert_eq!(
            alter_stored_table(&stored, "ALTER TABLE t DROP COLUMN p").unwrap(),
            format!("CREATE TABLE {T} (id int, q int, CHECK (q > 0))")
        );
        assert!(alter_stored_table(&stored, "ALTER TABLE t DROP COLUMN z").is_err());
    }

    #[test]
    fn drop_column_takes_each_check_that_uses_only_the_column() {
        let stored = format!(
            "CREATE TABLE {T} (a int CHECK (b > 0), b int, c int, \
             CHECK (b < 9), CHECK (b < c), CHECK (t.b <> 5))"
        );
        // The CHECKs of `b` go, also the one that was written with `a`. The
        // CHECK of `b` and `c` stays: the engine refuses that drop.
        assert_eq!(
            alter_stored_table(&stored, "ALTER TABLE t DROP COLUMN b").unwrap(),
            format!("CREATE TABLE {T} (a int, c int, CHECK (b < c))")
        );
        // PostgreSQL keeps the CHECK of `b` that was written with `a`. It
        // moves after the columns.
        let stored = format!(
            "CREATE TABLE {T} (a int CONSTRAINT k CHECK (b > 0) CONSTRAINT n CHECK (true) \
             CONSTRAINT own CHECK (a > 0) NOT NULL DEFAULT 1, b int, CONSTRAINT z CHECK (b < 9))"
        );
        assert_eq!(
            alter_stored_table(&stored, "ALTER TABLE t DROP COLUMN a").unwrap(),
            format!(
                "CREATE TABLE {T} (b int, CONSTRAINT z CHECK (b < 9), \
                 CONSTRAINT k CHECK (b > 0), CONSTRAINT n CHECK (true))"
            )
        );
        // CREATE TABLE writes the name of each CHECK into the stored text. A
        // CHECK without a name could get another name after the move.
        let stored = format!("CREATE TABLE {T} (a int CHECK (b > 0), b int)");
        let error = alter_stored_table(&stored, "ALTER TABLE t DROP COLUMN a").unwrap_err();
        assert!(error.to_string().contains("without a name"), "{error}");
    }

    #[test]
    fn other_alter_table_commands_are_refused() {
        let stored = format!("CREATE TABLE {T} (id int)");
        let error = alter_stored_table(&stored, "ALTER TABLE t ALTER COLUMN id SET STORAGE PLAIN")
            .unwrap_err();
        assert!(
            matches!(
                error,
                ParseError::Sqlstate {
                    sqlstate: crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn rename_table_changes_the_table_its_foreign_keys_and_its_column_references() {
        let to = "__turso_ns2200_u";
        let own = format!("CREATE TABLE {T} (a int CHECK (t.a > 0), t int, CHECK (a < t.t))");
        assert_eq!(
            rename_table_in_stored_table(&own, T, to).unwrap(),
            Some(format!(
                "CREATE TABLE {to} (a int CHECK (u.a > 0), t int, CHECK (a < u.t))"
            ))
        );
        let child = format!(
            "CREATE TABLE __turso_ns2200_c (t int REFERENCES {T} (a), \
             FOREIGN KEY (t) REFERENCES {T} (a))"
        );
        assert_eq!(
            rename_table_in_stored_table(&child, T, to).unwrap(),
            Some(format!(
                "CREATE TABLE __turso_ns2200_c (t int REFERENCES {to} (a), \
                 FOREIGN KEY (t) REFERENCES {to} (a))"
            ))
        );
        let other = "CREATE TABLE __turso_ns2200_o (t int CHECK (t > 0))";
        assert_eq!(rename_table_in_stored_table(other, T, to).unwrap(), None);
    }

    #[test]
    fn rename_column_changes_each_place_that_names_the_column() {
        let own = format!(
            "CREATE TABLE {T} (a int CHECK (a > 0), b text DEFAULT 'a', \
             c int GENERATED ALWAYS AS (a * 2) STORED, a_type a, \
             PRIMARY KEY (a, b), CHECK (lower(b) <> 'a' AND t.a IS NOT NULL), \
             FOREIGN KEY (a) REFERENCES __turso_ns2200_p (a))"
        );
        assert_eq!(
            rename_column_in_stored_table(&own, T, "a", "n").unwrap(),
            Some(format!(
                "CREATE TABLE {T} (n int CHECK (n > 0), b text DEFAULT 'a', \
                 c int GENERATED ALWAYS AS (n * 2) STORED, a_type a, \
                 PRIMARY KEY (n, b), CHECK (lower(b) <> 'a' AND t.n IS NOT NULL), \
                 FOREIGN KEY (n) REFERENCES __turso_ns2200_p (a))"
            ))
        );
        let child = format!(
            "CREATE TABLE __turso_ns2200_c (a int REFERENCES {T} (a), b int, \
             FOREIGN KEY (b) REFERENCES {T} (a))"
        );
        assert_eq!(
            rename_column_in_stored_table(&child, T, "a", "n").unwrap(),
            Some(format!(
                "CREATE TABLE __turso_ns2200_c (a int REFERENCES {T} (n), b int, \
                 FOREIGN KEY (b) REFERENCES {T} (n))"
            ))
        );
        let other = "CREATE TABLE __turso_ns2200_o (a int CHECK (a > 0))";
        assert_eq!(
            rename_column_in_stored_table(other, T, "a", "n").unwrap(),
            None
        );
    }

    /// pg_query quotes a new name that is a keyword. The keyword `user` in the text stays.
    #[test]
    fn rename_column_to_the_spelling_of_a_keyword_quotes_the_name() {
        let stored = format!("CREATE TABLE {T} (c text DEFAULT user, CHECK (c <> user))");
        assert_eq!(
            rename_column_in_stored_table(&stored, T, "c", "user").unwrap(),
            Some(format!(
                "CREATE TABLE {T} (\"user\" text DEFAULT user, CHECK (\"user\" <> user))"
            ))
        );
    }

    #[test]
    fn rename_refuses_an_expression_that_it_cannot_walk() {
        let stored = format!("CREATE TABLE {T} (a xml, CHECK (xmlelement(name x, a) IS NOT NULL))");
        let error = rename_column_in_stored_table(&stored, T, "a", "n").unwrap_err();
        assert!(
            matches!(
                error,
                ParseError::Sqlstate {
                    sqlstate: crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    /// Each unqualified call: its name, its argument count and the statement text from its offset.
    fn calls(statement: &str) -> Vec<(String, usize, &str)> {
        unqualified_calls_of_table_statement(statement)
            .unwrap()
            .into_iter()
            .map(|call| (call.name, call.args, &statement[call.location..]))
            .collect()
    }

    #[test]
    fn unqualified_calls_are_the_calls_of_the_stored_expressions_with_their_places() {
        assert_eq!(
            calls(
                "CREATE TABLE t (a int DEFAULT f(g(1), 2), b int CHECK (public.h(b) > \"F\" ( )), \
                 c int GENERATED ALWAYS AS (f(a)) STORED, CHECK (count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
            ),
            [
                (
                    "f".to_string(),
                    2,
                    "f(g(1), 2), b int CHECK (public.h(b) > \"F\" ( )), \
                 c int GENERATED ALWAYS AS (f(a)) STORED, CHECK (count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
                ),
                (
                    "g".to_string(),
                    1,
                    "g(1), 2), b int CHECK (public.h(b) > \"F\" ( )), \
                 c int GENERATED ALWAYS AS (f(a)) STORED, CHECK (count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
                ),
                (
                    "F".to_string(),
                    0,
                    "\"F\" ( )), \
                 c int GENERATED ALWAYS AS (f(a)) STORED, CHECK (count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
                ),
                (
                    "f".to_string(),
                    1,
                    "f(a)) STORED, CHECK (count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
                ),
                (
                    "count".to_string(),
                    0,
                    "count(*) > 0), \
                 d text DEFAULT substring('x' from 1))"
                ),
            ]
        );
        assert_eq!(
            calls("ALTER TABLE t ADD COLUMN v int DEFAULT k() CHECK (pos(v))"),
            [
                ("k".to_string(), 0, "k() CHECK (pos(v))"),
                ("pos".to_string(), 1, "pos(v))"),
            ]
        );
        assert_eq!(
            calls("ALTER TABLE t ADD CONSTRAINT c CHECK (pos(v))"),
            [("pos".to_string(), 1, "pos(v))")]
        );
        assert_eq!(
            calls("ALTER TABLE t ALTER COLUMN v SET DEFAULT k(1)"),
            [("k".to_string(), 1, "k(1)")]
        );
        assert_eq!(calls("ALTER TABLE t DROP COLUMN v"), []);
        assert_eq!(
            calls("CREATE POLICY p ON t USING (a = (SELECT f(1))) WITH CHECK (s.g(a) AND h())"),
            [
                ("f".to_string(), 1, "f(1))) WITH CHECK (s.g(a) AND h())"),
                ("h".to_string(), 0, "h())"),
            ]
        );
    }

    #[test]
    fn unqualified_calls_refuse_an_expression_with_a_part_that_the_walk_does_not_read() {
        for statement in [
            "CREATE TABLE t (a int CHECK (a > (SELECT f(1))))",
            "CREATE TABLE t (a int CHECK (sum(a) OVER (PARTITION BY f(a)) > 0))",
            "CREATE TABLE t (a xml CHECK (xmlelement(name x, f(a)) IS NOT NULL))",
            "CREATE POLICY p ON t USING (a = (SELECT f(b) FROM u))",
            "CREATE POLICY p ON t USING (a = (WITH w AS (SELECT f(1)) SELECT 1))",
        ] {
            let error = unqualified_calls_of_table_statement(statement).unwrap_err();
            assert!(
                matches!(
                    error,
                    ParseError::Sqlstate {
                        sqlstate: crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                        ..
                    }
                ),
                "{statement}: {error:?}"
            );
        }
    }

    #[test]
    fn a_name_longer_than_an_identifier_of_postgresql_stays_whole() {
        let long = format!("__turso_ns2200_{}", "x".repeat(63));
        let stored = format!("CREATE TABLE {long} (a int)");
        assert_eq!(
            alter_stored_table(&stored, "ALTER TABLE t ADD COLUMN b int").unwrap(),
            format!("CREATE TABLE {long} (a int, b int)")
        );
    }
}
