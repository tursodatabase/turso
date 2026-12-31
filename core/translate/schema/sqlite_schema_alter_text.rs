//! The functions that the `UPDATE` of `sqlite_schema` calls for `ALTER TABLE ... RENAME`
//! and `ALTER COLUMN`: they give each schema row its new name and its new SQL text.

use crate::ast::{self, ForeignKeyClause, Name};
use crate::function::AlterTableFunc;
use crate::numeric::Numeric;
use crate::schema::alter_table::{
    names_trigger_row, on_clause_names_renamed_table, on_clause_qualifiers, rename_identifiers,
    rewrite_check_expr_table_refs, rewrite_column_level_fk_parent_columns_if_needed,
    rewrite_column_references_if_needed, rewrite_fk_parent_cols_if_self_ref,
    rewrite_fk_parent_table_if_needed, rewrite_inline_col_fk_target_if_needed,
    rewrite_trigger_table_refs, rewrite_view_for_table_rename, table_qualifiers, TriggerRowColumns,
};
use crate::sync::Arc;
use crate::turso_assert;
use crate::types::Text;
use crate::util::normalize_ident;
use crate::vdbe::execute::with_alter_resolver;
use crate::vdbe::registers::Registers;
use crate::{Connection, LimboError, Result, Value};

/// Runs `alter_func` for one row of `sqlite_schema`. The five columns of the row and the
/// arguments of the function are in the registers from `start_reg`. The five columns of
/// the new row go to the registers from `dest`.
pub(crate) fn exec_alter_table_function(
    alter_func: &AlterTableFunc,
    registers: &mut Registers,
    start_reg: usize,
    dest: usize,
    connection: &Arc<Connection>,
) -> Result<()> {
    let r#type = &registers[start_reg].get_value().clone();
    let Value::Text(entry_type) = r#type else {
        panic!("sqlite_schema.type should be TEXT")
    };

    let Value::Text(name) = &registers[start_reg + 1].get_value() else {
        panic!("sqlite_schema.name should be TEXT")
    };
    let name = name.to_string();

    let Value::Text(tbl_name) = &registers[start_reg + 2].get_value() else {
        panic!("sqlite_schema.tbl_name should be TEXT")
    };
    let tbl_name = tbl_name.to_string();

    let Value::Numeric(Numeric::Integer(root_page)) = &registers[start_reg + 3].get_value().clone()
    else {
        panic!("sqlite_schema.root_page should be INTEGER")
    };

    let sql = &registers[start_reg + 4].get_value().clone();

    let (new_name, new_tbl_name, new_sql) = match alter_func {
        AlterTableFunc::RenameTable => {
            let original_rename_from = {
                match &registers[start_reg + 5].get_value() {
                    Value::Text(rename_from) => rename_from,
                    _ => panic!("rename_from parameter should be TEXT"),
                }
            };
            let rename_from =
                normalize_ident(connection.ident_rules(), original_rename_from.as_str());

            let original_rename_to = {
                match &registers[start_reg + 6].get_value() {
                    Value::Text(rename_to) => rename_to,
                    _ => panic!("rename_to parameter should be TEXT"),
                }
            };
            let rename_to = normalize_ident(connection.ident_rules(), original_rename_to.as_str());
            let Value::Text(database_name) = &registers[start_reg + 7].get_value() else {
                panic!("database name parameter should be TEXT")
            };
            let database_name = database_name.as_str().to_string();
            // The rows are rows of temp when the table is a table of
            // temp.
            let rows_of_temp = connection
                .namespace_name(crate::TEMP_DB_ID)
                .is_some_and(|temp| {
                    crate::schema::ident::same(connection.ident_rules(), &temp, &database_name)
                });
            let supports_namespaces = connection.dialect().facts().schema.supports_namespaces;
            let row_namespace = crate::namespace::demangle_name(supports_namespaces, &name).0;

            // Only the renamed table's own automatic indexes embed its
            // name. Another table can share the prefix (`t` and `t_x`),
            // so its `sqlite_autoindex_t_x_1` must stay untouched.
            // The old name comes from the statement, so compare it
            // with the `name` and `tbl_name` columns without case,
            // as SQLite does (`tbl_name=%Q COLLATE nocase` in
            // alter.c). Like SQLite, store the new name as the
            // statement wrote it.
            // An index with the name of its constraint keeps its
            // name.
            let renamed_autoindex = if connection.dialect().facts().schema.constraint_index_name
                == crate::dialect::ConstraintIndexName::TableAndNumber
                && crate::schema::ident::same(connection.ident_rules(), &tbl_name, &rename_from)
            {
                crate::util::renamed_automatic_index_name(
                    &normalize_ident(connection.ident_rules(), &name),
                    &rename_from,
                    original_rename_to.as_str(),
                )
            } else {
                None
            };
            let new_name = if let Some(index_name) = renamed_autoindex {
                index_name
            } else if crate::schema::ident::same(connection.ident_rules(), &name, &rename_from) {
                original_rename_to.to_string()
            } else {
                name
            };

            // A TEMP trigger can be on a table of another database
            // with the name of the renamed table, as `ON main.t`.
            // Its row keeps its `tbl_name`.
            let mut trigger_on_other_table = false;

            let new_sql = 'sql: {
                let Value::Text(sql) = sql else {
                    break 'sql None;
                };
                match rewrite_stored_sql_for_alter(
                    connection,
                    entry_type.as_str(),
                    *root_page,
                    sql.as_str(),
                    &crate::dialect::TableChange::RenameTable {
                        from: original_rename_from.as_str(),
                        to: original_rename_to.as_str(),
                    },
                )? {
                    crate::dialect::StoredRewrite::Text(sql) => break 'sql Some(sql),
                    crate::dialect::StoredRewrite::Unchanged => break 'sql None,
                    crate::dialect::StoredRewrite::ByEngine => {}
                }
                let cmd = parse_schema_sql_for_alter(
                    connection.dialect().as_ref(),
                    entry_type.as_str(),
                    *root_page,
                    sql.as_str(),
                )?;
                let Some(ast::Cmd::Stmt(stmt)) = cmd else {
                    return Err(LimboError::InternalError(
                        "Unexpected command during ALTER TABLE RENAME processing".to_string(),
                    ));
                };

                match stmt {
                    ast::Stmt::CreateIndex {
                        tbl_name,
                        unique,
                        if_not_exists,
                        idx_name,
                        columns,
                        mut where_clause,
                        using,
                        with_clause,
                    } => {
                        if !crate::schema::ident::same(
                            connection.ident_rules(),
                            tbl_name.as_str(),
                            &rename_from,
                        ) {
                            break 'sql None;
                        }

                        // Like SQLite, rename the table in column
                        // references such as `t.b` in the WHERE of a
                        // partial index. Else the index no longer binds.
                        // Index expressions cannot have such references.
                        if let Some(expr) = where_clause.as_deref_mut() {
                            rewrite_check_expr_table_refs(
                                connection.ident_rules(),
                                expr,
                                &rename_from,
                                &rename_to,
                            );
                        }

                        Some(
                            ast::Stmt::CreateIndex {
                                tbl_name: ast::Name::exact(original_rename_to.to_string()),
                                unique,
                                if_not_exists,
                                idx_name,
                                columns,
                                where_clause,
                                using,
                                with_clause,
                            }
                            .to_string(),
                        )
                    }
                    ast::Stmt::CreateTable {
                        tbl_name,
                        temporary,
                        if_not_exists,
                        body,
                    } => {
                        let renames_this_table = crate::schema::ident::same(
                            connection.ident_rules(),
                            tbl_name.name.as_str(),
                            &rename_from,
                        );

                        let ast::CreateTableBody::ColumnsAndConstraints {
                            mut columns,
                            mut constraints,
                            options,
                        } = body
                        else {
                            return Err(LimboError::InternalError(
                                "CREATE TABLE AS SELECT schemas cannot be altered".to_string(),
                            ));
                        };

                        let mut any_change = false;

                        // Rewrite FK targets in both paths
                        for c in &mut constraints {
                            if let ast::TableConstraint::ForeignKey { clause, .. } =
                                &mut c.constraint
                            {
                                any_change |= rewrite_fk_parent_table_if_needed(
                                    connection.ident_rules(),
                                    clause,
                                    &rename_from,
                                    original_rename_to.as_str(),
                                );
                            }
                        }
                        for col in &mut columns {
                            any_change |= rewrite_inline_col_fk_target_if_needed(
                                connection.ident_rules(),
                                col,
                                &rename_from,
                                original_rename_to.as_str(),
                            );
                        }

                        // Rewrite table-qualified refs in CHECK constraints
                        // (e.g. t1.a > 0 → t2.a > 0)
                        if renames_this_table {
                            for c in &mut constraints {
                                if let ast::TableConstraint::Check {
                                    ref mut expr,
                                    ref mut source,
                                } = c.constraint
                                {
                                    rewrite_check_expr_table_refs(
                                        connection.ident_rules(),
                                        expr,
                                        &rename_from,
                                        &rename_to,
                                    );
                                    // The captured source text no longer
                                    // matches the rewritten expression.
                                    *source = None;
                                }
                            }
                            for col in &mut columns {
                                for cc in &mut col.constraints {
                                    if let ast::ColumnConstraint::Check {
                                        ref mut expr,
                                        ref mut source,
                                    } = cc.constraint
                                    {
                                        rewrite_check_expr_table_refs(
                                            connection.ident_rules(),
                                            expr,
                                            &rename_from,
                                            &rename_to,
                                        );
                                        *source = None;
                                    }
                                }
                            }
                        }

                        if renames_this_table {
                            // Rebuild with new table identifier so SQL persists the new name.
                            let new_stmt = ast::Stmt::CreateTable {
                                tbl_name: ast::QualifiedName {
                                    namespace: None,
                                    name: ast::Name::exact(original_rename_to.to_string()),
                                    alias: None,
                                },
                                temporary,
                                if_not_exists,
                                body: ast::CreateTableBody::ColumnsAndConstraints {
                                    columns,
                                    constraints,
                                    options,
                                },
                            };
                            Some(
                                connection
                                    .dialect()
                                    .stored_sql()
                                    .format_rewritten_table_sql(&new_stmt)?,
                            )
                        } else {
                            // Other tables: only emit if we actually changed their FK targets.
                            if !any_change {
                                break 'sql None;
                            }
                            let new_stmt = ast::Stmt::CreateTable {
                                tbl_name,
                                temporary,
                                if_not_exists,
                                body: ast::CreateTableBody::ColumnsAndConstraints {
                                    columns,
                                    constraints,
                                    options,
                                },
                            };
                            Some(
                                connection
                                    .dialect()
                                    .stored_sql()
                                    .format_rewritten_table_sql(&new_stmt)?,
                            )
                        }
                    }
                    ast::Stmt::CreateVirtualTable(ast::CreateVirtualTable {
                        tbl_name,
                        if_not_exists,
                        module_name,
                        args,
                    }) => {
                        if !crate::schema::ident::same(
                            connection.ident_rules(),
                            tbl_name.name.as_str(),
                            &rename_from,
                        ) {
                            None
                        } else {
                            let new_stmt = ast::Stmt::CreateVirtualTable(ast::CreateVirtualTable {
                                tbl_name: ast::QualifiedName {
                                    namespace: tbl_name.namespace,
                                    name: ast::Name::exact(original_rename_to.to_string()),
                                    alias: None,
                                },
                                if_not_exists,
                                module_name,
                                args,
                            });
                            Some(new_stmt.to_string())
                        }
                    }
                    ast::Stmt::CreateTrigger {
                        temporary,
                        if_not_exists,
                        trigger_name,
                        time,
                        event,
                        tbl_name: trigger_tbl_name,
                        for_each_row,
                        mut when_clause,
                        mut commands,
                    } => {
                        // The trigger's SQL names the table by its bare
                        // name or with a qualifier, not by its stored
                        // name. A bare name is the table only in a
                        // trigger of the table's namespace.
                        let (table_namespace, from) =
                            crate::namespace::demangle_name(supports_namespaces, &rename_from);
                        let (_, to) = crate::namespace::demangle_name(
                            supports_namespaces,
                            original_rename_to.as_str(),
                        );
                        let qualifiers = connection.with_schema(crate::MAIN_DB_ID, |schema| {
                            table_qualifiers(schema, table_namespace, &database_name, rows_of_temp)
                        });
                        // The tables and views with the old name, see
                        // [rewrite_trigger_table_refs]. A qualifier
                        // `new` or `old` of the trigger can name the
                        // renamed table or the row of the trigger, see
                        // [TriggerRowColumns]. The schema still has the
                        // table under its old name.
                        let rows_database_id =
                            connection.get_database_id_by_name(&database_name).ok();
                        let names_row = names_trigger_row(connection.ident_rules(), from);
                        let (tables, trigger_table_columns) = match rows_database_id {
                            Some(database_id) => with_alter_resolver(connection, |resolver| {
                                let tables = crate::translate::alter::tables_with_old_name(
                                    resolver,
                                    connection,
                                    database_id,
                                    crate::namespace::NamespaceRef {
                                        database_id,
                                        id: table_namespace,
                                    },
                                    from,
                                );
                                let trigger_table = names_row.then_some(()).and_then(|_| {
                                    crate::translate::alter::trigger_row_column_names(
                                        resolver,
                                        database_id,
                                        &normalize_ident(
                                            connection.ident_rules(),
                                            trigger_tbl_name.name.as_str(),
                                        ),
                                        trigger_tbl_name
                                            .namespace
                                            .as_ref()
                                            .map(|database| database.as_str()),
                                    )
                                });
                                (Some(tables), trigger_table)
                            }),
                            None => (None, None),
                        };
                        let on_renamed_table = on_clause_names_renamed_table(
                            connection.ident_rules(),
                            &trigger_tbl_name,
                            &rename_from,
                            true,
                            on_clause_qualifiers(rows_of_temp, qualifiers.as_deref()),
                        );
                        trigger_on_other_table = !on_renamed_table;
                        let new_trigger_tbl_name = if on_renamed_table {
                            ast::QualifiedName {
                                namespace: trigger_tbl_name.namespace,
                                name: ast::Name::exact(original_rename_to.to_string()),
                                alias: None,
                            }
                        } else {
                            trigger_tbl_name
                        };
                        let kept_name = rewrite_trigger_table_refs(
                            connection.ident_rules(),
                            when_clause.as_deref_mut(),
                            &mut commands,
                            from,
                            to,
                            row_namespace == table_namespace,
                            row_namespace == table_namespace,
                            qualifiers.as_deref(),
                            tables.as_ref().map(|_| TriggerRowColumns {
                                event: &event,
                                trigger_table: trigger_table_columns.as_deref(),
                            }),
                            tables.as_ref(),
                        );
                        // ALTER TABLE refuses a rename that breaks a
                        // name of a TEMP trigger before this program
                        // runs, see rewrite_trigger_sql_for_table_rename.
                        // A trigger of another database names no table
                        // of another database, and with two equal
                        // flags, no column name keeps the old name.
                        turso_assert!(kept_name.is_none(), "the rename breaks a name of a trigger");

                        Some(
                            ast::Stmt::CreateTrigger {
                                temporary,
                                if_not_exists,
                                trigger_name,
                                time,
                                event,
                                tbl_name: new_trigger_tbl_name,
                                for_each_row,
                                when_clause,
                                commands,
                            }
                            .to_string(),
                        )
                    }
                    // The arm uses no field: it gives the statement to
                    // `rewrite_view_for_table_rename`, which lists the fields.
                    // ast-grep-ignore: no-rest-in-ast-patterns
                    view @ ast::Stmt::CreateView { .. } => {
                        // The view text names the table as its own SQL
                        // does: by its bare name, maybe with a qualifier.
                        let (table_namespace, from) =
                            crate::namespace::demangle_name(supports_namespaces, &rename_from);
                        let (_, to) = crate::namespace::demangle_name(
                            supports_namespaces,
                            original_rename_to.as_str(),
                        );
                        let qualifiers = connection.with_schema(crate::MAIN_DB_ID, |schema| {
                            table_qualifiers(schema, table_namespace, &database_name, rows_of_temp)
                        });
                        // The tables and views with the old name, see
                        // [rewrite_view_for_table_rename]. The schema
                        // still has the table under its old name.
                        let tables = connection.get_database_id_by_name(&database_name).ok().map(
                            |database_id| {
                                with_alter_resolver(connection, |resolver| {
                                    crate::translate::alter::tables_with_old_name(
                                        resolver,
                                        connection,
                                        database_id,
                                        crate::namespace::NamespaceRef {
                                            database_id,
                                            id: table_namespace,
                                        },
                                        from,
                                    )
                                })
                            },
                        );
                        rewrite_view_for_table_rename(
                            connection.ident_rules(),
                            view,
                            from,
                            to,
                            row_namespace == table_namespace,
                            qualifiers.as_deref(),
                            tables.as_ref(),
                        )
                        .map(|(new_sql, _)| new_sql)
                    }
                    _ => None,
                }
            };

            let new_tbl_name = if !trigger_on_other_table
                && crate::schema::ident::same(connection.ident_rules(), &tbl_name, &rename_from)
            {
                original_rename_to.to_string()
            } else {
                tbl_name
            };
            (new_name, new_tbl_name, new_sql)
        }
        AlterTableFunc::AlterColumn | AlterTableFunc::RenameColumn => {
            let original_table = {
                match &registers[start_reg + 5].get_value() {
                    Value::Text(table) => table,
                    _ => panic!("table parameter should be TEXT"),
                }
            };
            let table = normalize_ident(connection.ident_rules(), original_table.as_str());

            let original_rename_from = {
                match &registers[start_reg + 6].get_value() {
                    Value::Text(rename_from) => rename_from,
                    _ => panic!("rename_from parameter should be TEXT"),
                }
            };
            let rename_from =
                normalize_ident(connection.ident_rules(), original_rename_from.as_str());

            let column_def = {
                match &registers[start_reg + 7].get_value() {
                    Value::Text(column_def) => column_def.as_str(),
                    _ => panic!("rename_to parameter should be TEXT"),
                }
            };

            let column_def = connection
                .dialect()
                .parse_internal_column_definition(column_def)?;
            let Value::Numeric(Numeric::Integer(table_has_row_id)) =
                registers[start_reg + 8].get_value()
            else {
                panic!("row id parameter should be INTEGER")
            };
            // A name of the row id in double quotes is no string when the
            // table has a row id, see [rename_identifiers].
            let row_id_names: &[&str] = if *table_has_row_id != 0 {
                connection.dialect().facts().names.row_id_names
            } else {
                &[]
            };

            let new_sql = 'sql: {
                let Value::Text(sql) = sql else {
                    break 'sql None;
                };
                // ALTER COLUMN on PostgreSQL text fails before anything is stored.
                if matches!(alter_func, AlterTableFunc::RenameColumn) {
                    match rewrite_stored_sql_for_alter(
                        connection,
                        entry_type.as_str(),
                        *root_page,
                        sql.as_str(),
                        &crate::dialect::TableChange::RenameColumn {
                            table: original_table.as_str(),
                            from: original_rename_from.as_str(),
                            to: column_def.col_name.as_str(),
                        },
                    )? {
                        crate::dialect::StoredRewrite::Text(sql) => break 'sql Some(sql),
                        crate::dialect::StoredRewrite::Unchanged => break 'sql None,
                        crate::dialect::StoredRewrite::ByEngine => {}
                    }
                }
                let cmd = parse_schema_sql_for_alter(
                    connection.dialect().as_ref(),
                    entry_type.as_str(),
                    *root_page,
                    sql.as_str(),
                )?;
                let Some(ast::Cmd::Stmt(stmt)) = cmd else {
                    return Err(LimboError::InternalError(
                        "Unexpected command during ALTER TABLE RENAME COLUMN processing"
                            .to_string(),
                    ));
                };

                match stmt {
                    ast::Stmt::CreateIndex {
                        tbl_name,
                        mut columns,
                        unique,
                        if_not_exists,
                        idx_name,
                        mut where_clause,
                        using,
                        mut with_clause,
                    } => {
                        if !crate::schema::ident::same(
                            connection.ident_rules(),
                            &table,
                            tbl_name.as_str(),
                        ) {
                            break 'sql None;
                        }

                        // SQLite reads no row id in an index expression.
                        for column in &mut columns {
                            rename_identifiers(
                                connection.ident_rules(),
                                column.expr.as_mut(),
                                &rename_from,
                                column_def.col_name.as_str(),
                                &[],
                            );
                        }

                        if let Some(ref mut wc) = where_clause {
                            rename_identifiers(
                                connection.ident_rules(),
                                wc,
                                &rename_from,
                                column_def.col_name.as_str(),
                                row_id_names,
                            );
                        }

                        if let Some(using) = &using {
                            let syms = connection.syms.read();
                            let Some(index_method) = syms.index_methods.get(using.as_str()) else {
                                return Err(LimboError::InternalError(format!(
                                    "index method {using} not found during ALTER TABLE RENAME COLUMN"
                                )));
                            };
                            index_method.rename_column_in_with_clause(
                                &mut with_clause,
                                &rename_from,
                                column_def.col_name.as_str(),
                            )?;
                        }

                        Some(
                            ast::Stmt::CreateIndex {
                                tbl_name,
                                columns,
                                unique,
                                if_not_exists,
                                idx_name,
                                where_clause,
                                using,
                                with_clause,
                            }
                            .to_string(),
                        )
                    }
                    ast::Stmt::CreateTable {
                        tbl_name,
                        body,
                        temporary,
                        if_not_exists,
                    } => {
                        let ast::CreateTableBody::ColumnsAndConstraints {
                            mut columns,
                            mut constraints,
                            options,
                        } = body
                        else {
                            return Err(LimboError::InternalError(
                                "CREATE TABLE AS SELECT schemas cannot be altered".to_string(),
                            ));
                        };

                        if crate::schema::ident::same(
                            connection.ident_rules(),
                            tbl_name.name.as_str(),
                            &table,
                        ) {
                            // This is the table being altered - update its column
                            let Some(column) = columns.iter_mut().find(|column| {
                                crate::schema::ident::same(
                                    connection.ident_rules(),
                                    column.col_name.as_str(),
                                    &rename_from,
                                )
                            }) else {
                                // MVCC/temp-schema rewrite can reach an already-updated
                                // CREATE TABLE SQL image for the target table. Treat that
                                // as idempotent and keep the existing SQL text.
                                break 'sql None;
                            };

                            match alter_func {
                                AlterTableFunc::AlterColumn => *column = column_def.clone(),
                                AlterTableFunc::RenameColumn => {
                                    column.col_name = column_def.col_name.clone()
                                }
                                _ => unreachable!(),
                            }

                            // Update table-level constraints (PRIMARY KEY, UNIQUE, FOREIGN KEY)
                            for constraint in &mut constraints {
                                match &mut constraint.constraint {
                                    ast::TableConstraint::PrimaryKey {
                                        columns: pk_cols, ..
                                    } => {
                                        for col in pk_cols {
                                            rename_identifiers(
                                                connection.ident_rules(),
                                                col.expr.as_mut(),
                                                &rename_from,
                                                column_def.col_name.as_str(),
                                                row_id_names,
                                            );
                                        }
                                    }
                                    ast::TableConstraint::Unique {
                                        columns: uniq_cols, ..
                                    } => {
                                        for col in uniq_cols {
                                            rename_identifiers(
                                                connection.ident_rules(),
                                                col.expr.as_mut(),
                                                &rename_from,
                                                column_def.col_name.as_str(),
                                                row_id_names,
                                            );
                                        }
                                    }
                                    ast::TableConstraint::ForeignKey {
                                        columns: child_cols,
                                        clause,
                                        ..
                                    } => {
                                        // Update child columns in this table's FK definitions
                                        for child_col in child_cols {
                                            if crate::schema::ident::same(
                                                connection.ident_rules(),
                                                child_col.col_name.as_str(),
                                                &rename_from,
                                            ) {
                                                child_col.col_name = Name::exact(
                                                    column_def.col_name.as_str().to_owned(),
                                                );
                                            }
                                        }
                                        rewrite_fk_parent_cols_if_self_ref(
                                            connection.ident_rules(),
                                            clause,
                                            tbl_name.name.as_str(),
                                            &rename_from,
                                            column_def.col_name.as_str(),
                                        );
                                    }
                                    ast::TableConstraint::Check {
                                        ref mut expr,
                                        ref mut source,
                                    } => {
                                        rename_identifiers(
                                            connection.ident_rules(),
                                            expr,
                                            &rename_from,
                                            column_def.col_name.as_str(),
                                            row_id_names,
                                        );
                                        *source = None;
                                    }
                                }
                            }

                            for col in &mut columns {
                                rewrite_column_references_if_needed(
                                    connection.ident_rules(),
                                    col,
                                    tbl_name.name.as_str(),
                                    &rename_from,
                                    column_def.col_name.as_str(),
                                    row_id_names,
                                )?;
                            }
                        } else {
                            // This is a different table, check if it has FKs referencing the renamed column
                            let mut fk_updated = false;

                            for constraint in &mut constraints {
                                if let ast::TableConstraint::ForeignKey {
                                    columns: _,
                                    clause:
                                        ForeignKeyClause {
                                            tbl_name,
                                            columns: parent_cols,
                                            ..
                                        },
                                    ..
                                } = &mut constraint.constraint
                                {
                                    // Check if this FK references the table being altered
                                    if crate::schema::ident::same(
                                        connection.ident_rules(),
                                        tbl_name.as_str(),
                                        &table,
                                    ) {
                                        // Update parent column references if they match the renamed column
                                        for parent_col in parent_cols {
                                            if crate::schema::ident::same(
                                                connection.ident_rules(),
                                                parent_col.col_name.as_str(),
                                                &rename_from,
                                            ) {
                                                parent_col.col_name = Name::exact(
                                                    column_def.col_name.as_str().to_owned(),
                                                );
                                                fk_updated = true;
                                            }
                                        }
                                    }
                                }
                            }
                            for col in &mut columns {
                                if rewrite_column_level_fk_parent_columns_if_needed(
                                    connection.ident_rules(),
                                    col,
                                    &table,
                                    &rename_from,
                                    column_def.col_name.as_str(),
                                ) {
                                    fk_updated = true;
                                }
                            }

                            // Only return updated SQL if we actually changed something
                            if !fk_updated {
                                break 'sql None;
                            }
                        }
                        let new_stmt = ast::Stmt::CreateTable {
                            tbl_name,
                            body: ast::CreateTableBody::ColumnsAndConstraints {
                                columns,
                                constraints,
                                options,
                            },
                            temporary,
                            if_not_exists,
                        };
                        Some(
                            connection
                                .dialect()
                                .stored_sql()
                                .format_rewritten_table_sql(&new_stmt)?,
                        )
                    }
                    // Trigger SQL is rewritten by separate UPDATE statements
                    // generated by alter.rs (via rewrite_trigger_sql_for_column_rename),
                    // so we skip triggers here to avoid redundant work.
                    _ => None,
                }
            };

            (name, tbl_name, new_sql)
        }
    };

    registers.set_value(dest, r#type.clone());
    registers.set_text(dest + 1, Text::from(new_name))?;
    registers.set_text(dest + 2, Text::from(new_tbl_name))?;
    registers.set_int(dest + 3, *root_page);

    if let Some(new_sql) = new_sql {
        registers.set_text(dest + 4, Text::from(new_sql))?;
    } else {
        registers.set_value(dest + 4, sql.clone());
    }
    Ok(())
}

/// Asks the dialect to apply `change` to a schema row's stored text. Only table and index
/// rows can hold PostgreSQL text. Other rows hold SQLite text, which core changes itself.
fn rewrite_stored_sql_for_alter(
    connection: &Connection,
    entry_type: &str,
    root_page: i64,
    sql: &str,
    change: &crate::dialect::TableChange<'_>,
) -> Result<crate::dialect::StoredRewrite> {
    let dialect = connection.dialect();
    if entry_type == "index" {
        return dialect.stored_sql().rewrite_stored_index_sql(sql, change);
    }
    if entry_type != "table" || root_page == 0 {
        return Ok(crate::dialect::StoredRewrite::ByEngine);
    }
    let rewrite = dialect.stored_sql().rewrite_stored_table_sql(sql, change)?;
    if let crate::dialect::StoredRewrite::Text(text) = &rewrite {
        // Parse the new text as a reopen would. If that fails, the statement fails and
        // the row keeps its old text.
        connection.with_schema(crate::MAIN_DB_ID, |schema| {
            dialect
                .stored_sql()
                .parse_table_sql(schema, text, root_page)
        })?;
    }
    Ok(rewrite)
}

fn parse_schema_sql_for_alter(
    dialect: &dyn crate::Dialect,
    entry_type: &str,
    root_page: i64,
    sql: &str,
) -> Result<Option<ast::Cmd>> {
    if entry_type == "table" && root_page != 0 {
        let stmt = dialect.stored_sql().parse_table_sql_ast(sql)?;
        if !matches!(stmt, ast::Stmt::CreateTable { .. }) {
            return Err(LimboError::Corrupt(
                "storage-backed table schema is not CREATE TABLE".to_string(),
            ));
        }
        return Ok(Some(ast::Cmd::Stmt(stmt)));
    }
    dialect.parse_internal(sql).map(|(cmd, _)| cmd)
}
