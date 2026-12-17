//! Changes to the stored text of a table. The stored text of a table of a
//! user is a PostgreSQL `CREATE TABLE` statement, and it stays one after
//! each `ALTER TABLE`: a change edits the tree that pg_query parses from the
//! text, and pg_query prints the new text. PostgreSQL has no such text. It
//! keeps a table as rows of pg_class, pg_attribute, pg_attrdef and
//! pg_constraint, and a rename there changes one row.

use pg_query::protobuf::{AlterTableType, ConstrType, CreateStmt, Node, RangeVar};
use pg_query::NodeEnum;

use crate::policy_condition::for_each_node;
use crate::translator::{bare_table_name, string_value};
use crate::{parse_stored_table, ParseError};

/// The stored text `stored` of a table after `statement`, an `ALTER TABLE`
/// statement with one `ADD COLUMN`, `DROP COLUMN` or `ADD CONSTRAINT`.
/// `statement` is the text that the session gave to the engine, so a
/// column or a constraint that it adds goes into the stored text as the
/// session wrote it there.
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
            create
                .table_elts
                .retain(|element| match element.node.as_ref() {
                    Some(NodeEnum::ColumnDef(column)) => column.colname != cmd.name,
                    // PostgreSQL drops a foreign key with one of its columns.
                    Some(NodeEnum::Constraint(constraint)) => {
                        constraint.contype != ConstrType::ConstrForeign as i32
                            || !constraint
                                .fk_attrs
                                .iter()
                                .any(|key| string_value(key) == Some(cmd.name.as_str()))
                    }
                    _ => true,
                });
            if create.table_elts.len() == columns {
                return Err(ParseError::internal_error(format!(
                    "the stored text of the table has no column \"{}\"",
                    cmd.name
                )));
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

/// The stored text `stored` of a table after the table with the engine name
/// `from` got the engine name `to`, or None when `stored` does not name the
/// table. `stored` names it when it is the text of that table, or when a
/// foreign key of it refers to that table.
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
        // An expression of the table can name a column with the name of
        // the table before it: `t.a`.
        let (from, to) = (bare_table_name(from), bare_table_name(to));
        for_each_column_ref(&mut create, &mut |fields| {
            if let [.., table, _column] = fields {
                rename_it(table, from, to);
            }
        })?;
    }
    changed.then(|| print_create_table(create)).transpose()
}

/// The stored text `stored` of a table after column `from` of the table
/// with the engine name `table` got the name `to`, or None when `stored`
/// does not name the column. `stored` names it when it is the text of that
/// table and the table has the column, or when a foreign key of it refers
/// to the column.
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
        // A column name with a table name before it can only name this
        // table, because an expression of a table reads no other table.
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

/// A function call that an expression of a table statement writes with no
/// schema before the name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnqualifiedCall {
    /// The byte offset of the function name in the statement.
    pub location: usize,
    pub name: String,
    /// The number of arguments that the call writes.
    pub args: usize,
}

/// The function calls with no schema in the expressions that `statement`
/// stores. `statement` is one CREATE TABLE statement, one ALTER TABLE
/// statement that adds a column or a constraint, one CREATE INDEX statement
/// or one CREATE POLICY statement. The expressions of a table are each
/// DEFAULT, each CHECK and the expression of each generated column. The
/// expressions of an index are its expression keys and its predicate. The
/// expressions of a policy are its USING and WITH CHECK conditions.
///
/// A call in a part that the walk does not read would have no place, so an
/// expression with such a part is refused: a node that the walk does not
/// know and a window, and for a table or an index a subquery. PostgreSQL
/// allows no subquery and no window in the expressions of a table or of an
/// index. A condition of a
/// policy can have a subquery. The walk reads a subquery that has no FROM,
/// no WITH and no WINDOW clause, and another subquery is refused.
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
                        // The grammar gives each call that a statement
                        // writes the place of its name (makeFuncCall).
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
            let definitions = alter
                .cmds
                .iter_mut()
                .filter_map(|cmd| match cmd.node.as_mut() {
                    Some(NodeEnum::AlterTableCmd(cmd)) => cmd.def.as_deref_mut(),
                    _ => None,
                });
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

/// The `CREATE TABLE` statement that `stored`, the stored text of a table,
/// is.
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

/// Removes from `create`, a `CREATE TABLE` statement, each UNIQUE constraint
/// that has exactly the columns of the PRIMARY KEY, in the same order.
/// PostgreSQL keeps one index for such constraints, and the key takes the
/// name of the first of them that has a name when the key has none
/// (transformIndexConstraints in parse_utilcmd.c). Returns whether it
/// removed a constraint.
///
/// PostgreSQL does this for the constraints of one statement. A UNIQUE
/// constraint that a later `ALTER TABLE` adds on the columns of the key is
/// a constraint of its own, with its own index. The stored text of a table
/// has the constraints of both statements. So a statement loses the
/// constraint before its text is stored (see `name_create_table`), and the
/// stored text is read as it is.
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
    // A constraint of a column has no column list: its column is the key.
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
    // PostgreSQL merges two constraints only when their indexes are equal.
    // The index of a key includes no other column, is not deferrable, and
    // does not treat two NULLs as equal.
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
                // DEFERRABLE and INITIALLY DEFERRED are nodes after the
                // constraint that they change. A constraint with one of them
                // stays, and a NOT DEFERRABLE or INITIALLY IMMEDIATE, which
                // changes nothing, goes with its constraint.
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

pub(crate) fn print_create_table(create: CreateStmt) -> Result<String, ParseError> {
    NodeEnum::CreateStmt(create)
        .deparse(pg_query::DeparseOptions::default())
        // pg_query fails to deparse only a node that it does not support.
        .map_err(|error| ParseError::not_supported(format!("this table definition: {error}")))
}

/// Calls `visit` with each constraint of `elements`, the elements of a
/// table: the constraints of the table and the constraints of each column.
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

/// Calls `visit` with the name parts of each column that an expression of
/// `create` names: a default, a CHECK constraint, the expression of a
/// generated column. An expression with a node that the walk does not know
/// is refused, because a name in it would keep its old value.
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

/// Gives `node` the name `to` if it is the name `from`.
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

    /// The text that the schema stores for the statement `sql`, which
    /// creates the table `t`.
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
            // The index of each of these constraints is not the index of
            // the key, so PostgreSQL keeps the constraint.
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

    /// ALTER TABLE adds a UNIQUE constraint on the column of the key to the
    /// stored text, and the stored text keeps it.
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
        // The schema load keeps the constraint. A statement with this text
        // loses it.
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
    fn other_alter_table_commands_are_refused() {
        let stored = format!("CREATE TABLE {T} (id int)");
        let error =
            alter_stored_table(&stored, "ALTER TABLE t ALTER COLUMN id SET NOT NULL").unwrap_err();
        assert!(
            matches!(
                error,
                ParseError::Sqlstate {
                    sqlstate: turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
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

    /// A new name that is a keyword stays a name: pg_query prints it in
    /// quotes, and the keyword `user` of the same text stays the keyword.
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
                    sqlstate: turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    /// Each call with no schema, as its name, its number of arguments and
    /// the text of the statement from its place.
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
                        sqlstate: turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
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
