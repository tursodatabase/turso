use crate::alloc::TursoIteratorExt;
use crate::ast;
use crate::namespace::NamespaceId;
use crate::schema::ident::{same, IdentRules};
use crate::schema::view::{
    columns_after_rename, columns_of_view, extract_cte_columns,
    extract_view_columns_with_source_names, gets_new_name, read_ctes, select_table_column_names,
    SourceSchemas, ViewBodyColumns, ViewColumnSchema, ViewTable,
};
use crate::translate::expand::{from_group, from_scope_items, FromGroup};
use crate::translate::expr::{skip_parens_and_collate, walk_expr_mut, WalkControl};
use crate::translate::plan::{
    left_using_column_sources, unqualified_column_sources, ColumnLookup, JoinInfo, JoinType,
    UnqualifiedColumnSources,
};
use crate::util::normalize_ident;
use crate::{
    schema::{Column, Schema},
    LimboError, Result,
};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::cell::RefCell;
use std::sync::Arc;

pub(crate) fn rewrite_fk_parent_cols_if_self_ref(
    rules: &dyn IdentRules,
    clause: &mut ast::ForeignKeyClause,
    table: &str,
    from: &str,
    to: &str,
) {
    for c in &mut clause.columns {
        if renames_fk_parent_col(rules, &clause.tbl_name, &c.col_name, table, from) {
            c.col_name = ast::Name::exact(to.to_owned());
        }
    }
}

/// Rewrite column name references; used in e.g. ALTER TABLE RENAME COLUMN
/// to rewrite references to the old column name to the new column name.
/// Replaces `Id(old)` and `Name(old)` with `Id(new)`, and updates the
/// column name in `Qualified(tbl, old)` and `DoublyQualified(schema, tbl, old)`
/// references. It also writes a name in double quotes with the new name as a
/// string in single quotes, see below. `row_id_names` are the names that name
/// the row id in `expr`, as SQLite's lookupName reads them: the names of a row
/// id of the dialect in a CHECK constraint or the WHERE clause of a partial
/// index of a table with a row id, and none in an index expression or a
/// generated column, where SQLite reads no row id, or in a table without one.
pub(crate) fn rename_identifiers(
    rules: &dyn IdentRules,
    expr: &mut ast::Expr,
    from: &str,
    to: &str,
    row_id_names: &[&str],
) {
    // The closure is infallible, so walk_expr_mut cannot fail.
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Id(ref name) | ast::Expr::Name(ref name)
                    if same(rules, name.as_str(), from) =>
                {
                    *e = ast::Expr::Id(ast::Name::exact(to.to_owned()));
                }
                // A name in double quotes with the new name names no column
                // of the table before the rename, so it is a string, as `"c"`
                // in `CHECK(a <> "c")`, unless it names the row id, as
                // `"rowid"` in `CHECK("rowid" > 5)`. As SQLite does before the
                // rename (renameFixQuotes), write a string in single quotes,
                // so that the column with the new name does not read it. A
                // name of the row id stays, and the column then reads it, as
                // in SQLite. This arm comes after the arm of the old name,
                // which a call that keeps the name gives as the new name too.
                ast::Expr::Id(ref name)
                    if name.quoted_with('"')
                        && same(rules, name.as_str(), to)
                        && !row_id_names.iter().any(|row_id| same(rules, row_id, to)) =>
                {
                    *e = ast::Expr::Literal(ast::Literal::String(name.as_literal()));
                }
                ast::Expr::Qualified(ref tbl, ref col_name)
                    if same(rules, col_name.as_str(), from) =>
                {
                    let tbl = tbl.clone();
                    *e = ast::Expr::Qualified(tbl, ast::Name::exact(to.to_owned()));
                }
                // SQLite binds `schema.tbl.col` in a CHECK, a generated column
                // or an index WHERE to the own table whatever the schema name
                // is, so the schema name does not decide here.
                ast::Expr::DoublyQualified(_, _, ref mut col_name)
                    if same(rules, col_name.as_str(), from) =>
                {
                    *col_name = ast::Name::exact(to.to_owned());
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

mod rename_column_view {
    use super::*;

    #[derive(Debug, Clone)]
    pub struct RewrittenView {
        pub sql: String,
        pub(crate) select_stmt: ast::Select,
        pub columns: crate::alloc::Vec<Column>,
    }

    /// `namespace` is the namespace of the view, where its names resolve.
    /// `schema` is the schema of the database of the view and of the renamed
    /// table, which has the name `target_db_name`. `double_quoted_strings` is
    /// the setting `dqs_dml` of the connection, see
    /// [ViewColumnRename::double_quoted_strings].
    #[expect(clippy::too_many_arguments)]
    pub fn rewrite_view_sql_for_column_rename(
        dialect: &dyn crate::dialect::Dialect,
        view_sql: &str,
        schema: &Schema,
        namespace: NamespaceId,
        target_table: &str,
        target_db_name: &str,
        old_column: &str,
        new_column: &str,
        double_quoted_strings: bool,
    ) -> Result<Option<RewrittenView>> {
        rewrite_view_sql_in_schemas(
            dialect,
            view_sql,
            SourceSchemas::of(schema),
            namespace,
            target_db_name,
            target_table,
            target_db_name,
            old_column,
            new_column,
            double_quoted_strings,
        )
    }

    /// The views of `view_namespace` of the schema of `schemas`, a namespace
    /// of the database `view_database`, that the rename of the column
    /// `old_column` of the table `target_table` of the database
    /// `target_db_name` to `new_column` changes, each with its name. The
    /// ALTER TABLE statement and the schema in memory rewrite the views with
    /// this function, so that they agree. `double_quoted_strings` is the
    /// setting `dqs_dml` of the connection, see
    /// [ViewColumnRename::double_quoted_strings].
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn rewrite_views_in_schemas(
        dialect: &dyn crate::dialect::Dialect,
        schemas: SourceSchemas,
        view_namespace: NamespaceId,
        view_database: &str,
        target_table: &str,
        target_db_name: &str,
        old_column: &str,
        new_column: &str,
        double_quoted_strings: bool,
    ) -> Result<Vec<(String, RewrittenView)>> {
        let mut rewrites = Vec::new();
        for (view_name, view) in schemas.schema().views(view_namespace) {
            if let Some(rewritten) = rewrite_view_sql_in_schemas(
                dialect,
                &view.sql,
                schemas,
                view_namespace,
                view_database,
                target_table,
                target_db_name,
                old_column,
                new_column,
                double_quoted_strings,
            )
            .map_err(|error| view_error_after_rename(view_name, error))?
            {
                rewrites.push((view_name.to_string(), rewritten));
            }
        }
        Ok(rewrites)
    }

    /// The error of the view `view_name` when the rename leaves a name of it
    /// without a column, or makes a name ambiguous (see
    /// [is_error_after_rename]), as SQLite's renameColumnParseError writes it:
    /// `error in view v after rename: ...`. Other errors stay as they are.
    fn view_error_after_rename(view_name: &str, error: LimboError) -> LimboError {
        match error {
            LimboError::UndefinedColumn(message) if is_error_after_rename(&message) => {
                LimboError::UndefinedColumn(format!(
                    "error in view {view_name} after rename: {message}"
                ))
            }
            error => error,
        }
    }

    /// [rewrite_view_sql_for_column_rename] of a view of any database, such
    /// as a TEMP view, which can read the renamed table of another database.
    /// `schemas` has the schemas where the body of the view finds its tables
    /// and views, and `namespace` is the namespace of the view, where its
    /// names resolve. `view_database` is the name of the database of the
    /// view, and `target_db_name` the name of the database of the renamed
    /// table.
    #[expect(clippy::too_many_arguments)]
    fn rewrite_view_sql_in_schemas(
        dialect: &dyn crate::dialect::Dialect,
        view_sql: &str,
        schemas: SourceSchemas,
        namespace: NamespaceId,
        view_database: &str,
        target_table: &str,
        target_db_name: &str,
        old_column: &str,
        new_column: &str,
        double_quoted_strings: bool,
    ) -> Result<Option<RewrittenView>> {
        let rules = schemas.ident_rules();
        let local_names = std::iter::once(normalize_ident(rules, view_database))
            .chain(
                schemas
                    .schema()
                    .namespace_name(namespace)
                    .map(|name| normalize_ident(rules, name)),
            )
            .collect();
        ViewColumnRename {
            dialect,
            schemas,
            namespace,
            local_names,
            target_table_norm: normalize_ident(rules, target_table),
            target_database: normalize_ident(rules, target_db_name),
            old_column,
            old_column_norm: normalize_ident(rules, old_column),
            new_column,
            new_column_norm: normalize_ident(rules, new_column),
            visiting_views: HashSet::default(),
            new_name_checks: NewNameChecks::default(),
            checks_new_names: true,
            double_quoted_strings,
            quote_fix: false,
        }
        .rewrite_view_sql(view_sql)
    }

    /// The CTEs that a SELECT of a view body reads.
    #[derive(Clone, Default)]
    struct ViewCtes {
        /// The columns of each CTE from before the rename, as the view column
        /// code finds them.
        columns: HashMap<String, ViewColumnSchema>,
        /// Each CTE as a FROM item.
        items: HashMap<String, RenameFromItem>,
    }

    /// Where a table or view that a view body reads is, see
    /// [ViewColumnRename::locate].
    struct ItemLocation<'a> {
        /// The schemas where the body of a view at this place finds its tables
        /// and views.
        schemas: SourceSchemas<'a>,
        namespace: NamespaceId,
        /// The names of the database, as [RenameFromItem::databases] has them.
        databases: Vec<String>,
    }

    /// The rename of the column `old_column` of the table `target_table` to
    /// `new_column` in the SQL of a view, and in the views that view reads.
    struct ViewColumnRename<'a> {
        dialect: &'a dyn crate::dialect::Dialect,
        /// The schemas where the body of the view finds its tables and views.
        /// As in SQLite, a TEMP view finds a name without a database
        /// qualifier in temp, else in main, else in the first attached
        /// database that has it.
        schemas: SourceSchemas<'a>,
        /// The namespace of the view being rewritten.
        namespace: NamespaceId,
        /// The names that a database qualifier of the view body gives to the
        /// database of the view: its name, and the name of the view's
        /// namespace when the namespace is stored, since a bound body
        /// qualifies tables with it.
        local_names: Vec<String>,
        target_table_norm: String,
        /// The name of the database of the renamed table, normalized.
        target_database: String,
        old_column: &'a str,
        old_column_norm: String,
        new_column: &'a str,
        new_column_norm: String,
        /// The views whose SQL is being rewritten, to refuse a view that is
        /// defined through itself.
        visiting_views: HashSet<String>,
        /// The checks of the names of the view being rewritten.
        new_name_checks: NewNameChecks,
        /// Whether a name of the new name is checked, see
        /// [check_name_of_new_column]. SQLite does not look up the name of
        /// some ORDER BY terms, see [order_by_term_looks_up_names].
        checks_new_names: bool,
        /// Whether a name in double quotes that names no column is a string,
        /// as the setting `dqs_dml` of the connection says. SQLite resolves
        /// the names of a view with this setting.
        double_quoted_strings: bool,
        /// Whether this walk only writes the strings with the new name in
        /// single quotes, and renames and checks nothing. As SQLite before
        /// the rename (renameFixQuotes), the rename of a view first walks it
        /// so, and then renames the column in the view that this walk wrote
        /// ([Self::rewrite_view_sql]), so that the rename finds no such string.
        /// A string with another name keeps its quotes, because the rename
        /// cannot change what it reads.
        quote_fix: bool,
    }

    impl<'a> ViewColumnRename<'a> {
        fn rewrite_view_sql(&mut self, view_sql: &str) -> Result<Option<RewrittenView>> {
            let cmd = crate::dialect::parse_statement(self.dialect, view_sql)
                .map_err(|e| LimboError::ParseError(format!("failed to parse view SQL: {e}")))?;
            let Some(ast::Cmd::Stmt(ast::Stmt::CreateView {
                temporary,
                if_not_exists,
                view_name,
                columns: view_columns,
                mut select,
            })) = cmd
            else {
                return Ok(None);
            };

            let current_view_name = normalize_ident(self.rules(), view_name.name.as_str());
            if !self.visiting_views.insert(current_view_name.clone()) {
                return Err(LimboError::ParseError(format!(
                    "view {current_view_name} is circularly defined"
                )));
            }

            // A view that this view reads is rewritten during the rewrite of
            // this view, with checks of its own names.
            let outer_checks = std::mem::take(&mut self.new_name_checks);
            let rewrite_result = (|| -> Result<Option<RewrittenView>> {
                let original_columns = self
                    .output_columns(&select, &view_columns, false, &ViewCtes::default())?
                    .flat_columns()?;

                let strings_written = self.double_quoted_strings
                    && !same(self.rules(), &self.old_column_norm, &self.new_column_norm)
                    && {
                        self.quote_fix = true;
                        let written = self.rewrite_select(&mut select, &[], &ViewCtes::default());
                        self.quote_fix = false;
                        written?
                    };
                let sql_changed =
                    self.rewrite_select(&mut select, &[], &ViewCtes::default())? || strings_written;
                std::mem::take(&mut self.new_name_checks).check()?;

                let final_columns: crate::alloc::Vec<Column> = self
                    .output_columns(&select, &view_columns, true, &ViewCtes::default())?
                    .columns
                    .into_iter()
                    .map(|vc| vc.column)
                    .try_collect()
                    .expect(crate::alloc::ALLOC_ERR_MSG);

                let columns_changed =
                    !columns_equivalent(self.rules(), &original_columns, &final_columns);

                if !sql_changed && !columns_changed {
                    return Ok(None);
                }

                if !sql_changed {
                    return Ok(Some(RewrittenView {
                        sql: view_sql.to_string(),
                        select_stmt: select,
                        columns: final_columns,
                    }));
                }
                let new_sql = ast::Stmt::CreateView {
                    temporary,
                    if_not_exists,
                    view_name,
                    columns: view_columns,
                    select,
                }
                .to_string();
                // The parser names a result column without an alias by its
                // text (ast::As::ImplicitColumnName), and the rename does not
                // change that name, as `c + 1` in `SELECT c + 1 FROM t`. So
                // the view in memory takes the SELECT of the new text, as a
                // load of the schema reads it.
                let Some(ast::Cmd::Stmt(ast::Stmt::CreateView {
                    select: select_stmt,
                    ..
                })) = crate::dialect::parse_statement(self.dialect, &new_sql).map_err(|e| {
                    LimboError::ParseError(format!("failed to parse view SQL: {e}"))
                })?
                else {
                    panic!("the text of a CREATE VIEW statement is no CREATE VIEW: {new_sql}");
                };
                Ok(Some(RewrittenView {
                    sql: new_sql,
                    select_stmt,
                    columns: final_columns,
                }))
            })();
            self.new_name_checks = outer_checks;
            self.visiting_views.remove(&current_view_name);
            rewrite_result
        }

        fn rewrite_select(
            &mut self,
            select: &mut ast::Select,
            outer_scopes: &[&[RenameFromItem]],
            outer_ctes: &ViewCtes,
        ) -> Result<bool> {
            let mut changed = false;

            // The CTEs that the SELECT reads: those of its WITH clause, and
            // those of the SELECTs around it, as in SQLite. So in
            // `WITH t AS (SELECT a FROM u) SELECT * FROM (SELECT a FROM t)`,
            // the subquery reads the CTE, not the table `t`.
            let mut ctes = ViewCtes {
                columns: extract_cte_columns(
                    self.namespace,
                    select,
                    self.schemas,
                    &outer_ctes.columns,
                )?,
                items: outer_ctes.items.clone(),
            };
            // SQLite resolves the names of a CTE only when a SELECT reads it
            // ([read_ctes]), so the error of the columns of a CTE that no
            // SELECT reads, as one with more than 2000 columns, does not stop
            // the rename. Such a CTE has no columns here.
            let read = match &select.with {
                Some(with_clause) => read_ctes(self.rules(), select, with_clause),
                None => Vec::new(),
            };
            if let Some(ref mut with_clause) = select.with {
                // As in SQLite, each CTE of a WITH clause is in scope in the
                // SELECT of each CTE of the clause: in its own SELECT, so the
                // recursive SELECT of `WITH RECURSIVE t(a) AS (SELECT 1 UNION
                // SELECT a+1 FROM t)` reads the CTE and not a table `t`, and
                // in the SELECT of an earlier CTE, as `t` in `WITH u AS
                // (SELECT a FROM t), t AS (SELECT 5 AS a) ...`. There, the
                // columns of a CTE have the names that the rename gives to
                // the columns of its SELECT before the SELECT is rewritten.
                let mut before = Vec::with_capacity(with_clause.ctes.len());
                for (cte, &is_read) in with_clause.ctes.iter().zip(&read) {
                    let name = normalize_ident(self.rules(), cte.tbl_name.as_str());
                    let before_cols = self.cte_column_names(cte, false, &ctes, is_read)?;
                    let renamed_cols = self.cte_column_names(cte, true, &ctes, is_read)?;
                    ctes.items.insert(
                        name.clone(),
                        self.derived_item(&None, before_cols.clone(), &renamed_cols),
                    );
                    before.push((name, before_cols));
                }
                for ((cte, (name, before_cols)), is_read) in
                    with_clause.ctes.iter_mut().zip(before).zip(read)
                {
                    // As a subquery in a FROM clause, the SELECT of a CTE
                    // reads the FROM items of the SELECTs around the SELECT
                    // of its WITH clause. The rename checks no name of a CTE
                    // that no SELECT reads, see [NewNameChecks::in_unread_cte].
                    let outer = self.new_name_checks.enter_cte(is_read);
                    let rewritten = self.rewrite_select(&mut cte.select, outer_scopes, &ctes);
                    self.new_name_checks.leave_cte(outer);
                    changed |= rewritten?;
                    let after_cols = self.cte_column_names(cte, true, &ctes, is_read)?;
                    ctes.items
                        .insert(name, self.derived_item(&None, before_cols, &after_cols));
                }
            }

            // The result aliases of each SELECT of the compound, see
            // [result_alias_item].
            let select_aliases: Vec<Option<RenameFromItem>> = one_selects(&select.body)
                .map(|one_select| match one_select {
                    ast::OneSelect::Select { columns, .. } => {
                        result_alias_item(self.rules(), columns)
                    }
                    ast::OneSelect::Values(_) => None,
                })
                .collect();
            // The sources of each SELECT of the compound, in order. The FROM
            // clauses come first, so that the ORDER BY terms resolve with the
            // result columns from before the rename changes them.
            let mut select_sources = Vec::with_capacity(1 + select.body.compounds.len());
            for (one_select, aliases) in one_selects_mut(&mut select.body).zip(&select_aliases) {
                select_sources.push(self.rewrite_from_of(
                    one_select,
                    &ctes,
                    outer_scopes,
                    aliases.as_ref(),
                    &mut changed,
                )?);
            }
            let order_by_terms: Vec<Option<OrderByTerm>> = select
                .order_by
                .iter()
                .map(|sorted_col| {
                    resolve_order_by_term(
                        self.rules(),
                        &select.body,
                        &select_sources,
                        &sorted_col.expr,
                        self.old_column,
                    )
                })
                .collect();
            for ((one_select, sources), aliases) in one_selects_mut(&mut select.body)
                .zip(&select_sources)
                .zip(&select_aliases)
            {
                self.rewrite_one_select_exprs(
                    one_select,
                    sources.as_deref(),
                    outer_scopes,
                    aliases.as_ref(),
                    &ctes,
                    &mut changed,
                )?;
            }
            // The SELECT of an ORDER BY term that no SELECT decides: the first
            // one that is not a VALUES.
            let scope_index = select_sources.iter().position(Option::is_some);

            for (sorted_col, term) in select.order_by.iter_mut().zip(order_by_terms) {
                if self.quote_fix
                    && compound_order_by_term_is_string(
                        self.rules(),
                        &select.body,
                        &select_sources,
                        &sorted_col.expr,
                        &self.old_column_norm,
                        &self.new_column_norm,
                        self.dialect.facts().names.row_id_names,
                    )
                {
                    changed |= write_strings_in_single_quotes(&mut sorted_col.expr)?;
                    continue;
                }
                let index = match term {
                    Some(OrderByTerm::Kept) => continue,
                    // Such a term names a column of a `*`, so it is no string.
                    Some(OrderByTerm::NewName) if self.quote_fix => continue,
                    Some(OrderByTerm::NewName) => {
                        let written = rename_order_by_name(
                            &mut sorted_col.expr,
                            ast::Name::exact(self.new_column.to_string()),
                        );
                        // SQLite keeps such a term, see [NewNameChecks::check].
                        self.new_name_checks
                            .note_name_sqlite_keeps(written.as_str());
                        changed = true;
                        continue;
                    }
                    Some(OrderByTerm::Select(index)) => Some(index),
                    None => scope_index,
                };
                if let Some((sources, aliases)) = index.and_then(|index| {
                    Some((
                        select_sources[index].as_ref()?,
                        select_aliases[index].as_ref(),
                    ))
                }) {
                    let term_checks_new_names = self.checks_new_names
                        && order_by_term_looks_up_names(
                            self.rules(),
                            &select.body,
                            sources,
                            &sorted_col.expr,
                            &self.old_column_norm,
                            &self.new_column_norm,
                            &self.new_name_checks,
                        );
                    let checks_new_names =
                        std::mem::replace(&mut self.checks_new_names, term_checks_new_names);
                    // As in SQLite, a name of the term can name a result alias
                    // of its SELECT, but no FROM item of a SELECT around it:
                    // resolveSelectStep resolves ORDER BY and GROUP BY
                    // without the outer name contexts. So a name in double
                    // quotes that no FROM item of the SELECT has is a string
                    // when double-quoted strings are on.
                    let term_scopes = with_alias_scope(aliases, &[]);
                    let rewritten = self.rewrite_expr(
                        &mut sorted_col.expr,
                        sources,
                        &term_scopes,
                        &ctes,
                        &mut changed,
                    );
                    self.checks_new_names = checks_new_names;
                    rewritten?;
                }
            }

            // As in SQLite, LIMIT and OFFSET name no column, also in a
            // subquery: resolveSelectStep resolves them with an empty
            // NameContext. So a name in double quotes there is a string when
            // double-quoted strings are on. A subquery in them reads the CTEs.
            if let Some(ref mut limit) = select.limit {
                for expr in std::iter::once(&mut limit.expr).chain(limit.offset.as_mut()) {
                    if self.quote_fix {
                        changed |= write_strings_in_single_quotes(expr)?;
                    }
                    self.rewrite_expr(expr, &[], &[], &ctes, &mut changed)?;
                }
            }

            Ok(changed)
        }

        /// Rewrites the FROM clause of `one_select`, a SELECT with the result
        /// aliases `aliases`, and returns its FROM items, or None for a
        /// VALUES.
        fn rewrite_from_of(
            &mut self,
            one_select: &mut ast::OneSelect,
            ctes: &ViewCtes,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            changed: &mut bool,
        ) -> Result<Option<Vec<RenameFromItem>>> {
            match one_select {
                ast::OneSelect::Select { from, .. } => Ok(Some(match from {
                    Some(from_clause) => {
                        self.rewrite_from_clause(from_clause, ctes, outer_scopes, aliases, changed)?
                    }
                    None => Vec::new(),
                })),
                ast::OneSelect::Values(_) => Ok(None),
            }
        }

        /// Rewrites the expressions of `one_select` outside its FROM clause,
        /// with the FROM items `sources` that [Self::rewrite_from_of] gave
        /// and the result aliases `aliases`.
        fn rewrite_one_select_exprs(
            &mut self,
            one_select: &mut ast::OneSelect,
            sources: Option<&[RenameFromItem]>,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            ctes: &ViewCtes,
            changed: &mut bool,
        ) -> Result<()> {
            match one_select {
                ast::OneSelect::Select {
                    columns,
                    from: _,
                    where_clause,
                    group_by,
                    window_clause,
                    distinctness,
                } => {
                    let sources = sources.expect("a SELECT has FROM items");
                    for col in columns {
                        if let ast::ResultColumn::Expr(expr, _) = col {
                            self.rewrite_expr(expr, sources, outer_scopes, ctes, changed)?;
                        }
                    }
                    for expr in distinctness
                        .iter_mut()
                        .flat_map(|distinctness| distinctness.exprs_mut())
                    {
                        self.rewrite_expr(expr, sources, outer_scopes, ctes, changed)?;
                    }
                    // As in SQLite, a name in the clauses after the result
                    // columns can name a result alias. A GROUP BY term names no
                    // FROM item of a SELECT around its SELECT, as an ORDER BY
                    // term, see [Self::rewrite_select].
                    let alias_scopes = with_alias_scope(aliases, outer_scopes);
                    let group_by_scopes = with_alias_scope(aliases, &[]);
                    let mut rewrite = |expr: &mut ast::Expr, scopes: &[&[RenameFromItem]]| {
                        self.rewrite_expr(expr, sources, scopes, ctes, changed)
                    };
                    if let Some(ref mut where_expr) = where_clause {
                        rewrite(where_expr, &alias_scopes)?;
                    }
                    if let Some(ref mut group_by) = group_by {
                        for expr in &mut group_by.exprs {
                            rewrite(expr, &group_by_scopes)?;
                        }
                        if let Some(ref mut having_expr) = group_by.having {
                            rewrite(having_expr, &alias_scopes)?;
                        }
                    }
                    for window_def in window_clause {
                        for expr in &mut window_def.window.partition_by {
                            rewrite(expr, &alias_scopes)?;
                        }
                        for sorted in &mut window_def.window.order_by {
                            rewrite(&mut sorted.expr, &alias_scopes)?;
                        }
                    }
                }
                ast::OneSelect::Values(values) => {
                    for row in values {
                        for expr in row {
                            self.rewrite_expr(expr, &[], outer_scopes, ctes, changed)?;
                        }
                    }
                }
            }
            Ok(())
        }

        /// Rewrites `from_clause`, and returns its FROM items. Its ON terms and
        /// the arguments of its table-valued functions can name the result
        /// aliases `aliases` of its SELECT, as in SQLite, which reads an ON
        /// term as a part of the WHERE clause. So an ON term can also name
        /// each item of the list, also an item after its join.
        fn rewrite_from_clause(
            &mut self,
            from_clause: &mut ast::FromClause,
            ctes: &ViewCtes,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            changed: &mut bool,
        ) -> Result<Vec<RenameFromItem>> {
            let mut sources = Vec::new();
            self.rewrite_from_item(
                &mut from_clause.select,
                true,
                &mut sources,
                ctes,
                outer_scopes,
                aliases,
                changed,
            )?;
            for join in &mut from_clause.joins {
                self.rewrite_join(join, &mut sources, ctes, outer_scopes, aliases, changed)?;
            }
            let on_scopes = with_alias_scope(aliases, outer_scopes);
            self.rewrite_on_terms(from_clause, &sources, &on_scopes, ctes, changed)?;
            if !self.quote_fix {
                note_join_changes(
                    self.rules(),
                    &sources,
                    &self.old_column_norm,
                    &self.new_column_norm,
                    &self.new_name_checks,
                )?;
                check_using_columns_of_groups(
                    self.rules(),
                    &sources,
                    &self.old_column_norm,
                    &self.new_column_norm,
                    &self.new_name_checks,
                )?;
            }
            Ok(sources)
        }

        /// Rewrites the ON terms of `from_clause`, a FROM list whose items put
        /// `sources` in scope, with the scopes `on_scopes` around them. The
        /// ON terms of a group in parentheses that is a part of the list
        /// ([FromGroup::PartOfList]) are terms of the list.
        fn rewrite_on_terms(
            &mut self,
            from_clause: &mut ast::FromClause,
            sources: &[RenameFromItem],
            on_scopes: &[&[RenameFromItem]],
            ctes: &ViewCtes,
            changed: &mut bool,
        ) -> Result<()> {
            if from_group(&from_clause.select, true) == Some(FromGroup::PartOfList) {
                let ast::SelectTable::Sub(group, _) = from_clause.select.as_mut() else {
                    unreachable!("only a group in parentheses is a part of the list");
                };
                self.rewrite_on_terms(group, sources, on_scopes, ctes, changed)?;
            }
            for join in &mut from_clause.joins {
                if let Some(ast::JoinConstraint::On(expr)) = &mut join.constraint {
                    self.rewrite_expr(expr, sources, on_scopes, ctes, changed)?;
                }
            }
            Ok(())
        }

        /// Rewrites `join`, a join of a FROM list whose items before it put
        /// `sources` in scope, and adds the sources of its item. Its ON term
        /// is rewritten with the other ON terms of the list
        /// ([Self::rewrite_on_terms]).
        fn rewrite_join(
            &mut self,
            join: &mut ast::JoinedSelectTable,
            sources: &mut Vec<RenameFromItem>,
            ctes: &ViewCtes,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            changed: &mut bool,
        ) -> Result<()> {
            self.rewrite_from_item(
                &mut join.table,
                false,
                sources,
                ctes,
                outer_scopes,
                aliases,
                changed,
            )?;
            let (right, left) = sources
                .split_last_mut()
                .expect("the item of the join is in sources");
            right.set_join(self.rules(), join, left);
            if let (Some(ast::JoinConstraint::Using(cols)), false) =
                (&join.constraint, self.quote_fix)
            {
                check_using_columns(
                    self.rules(),
                    cols,
                    sources,
                    &self.old_column_norm,
                    Some(&self.new_column_norm),
                    &self.new_name_checks,
                )?;
            }
            Ok(())
        }

        /// Rewrites the FROM item `select_table`, and adds the sources that it
        /// puts in scope to `sources`. A group in parentheses puts its items
        /// in scope as the planner reads it ([from_group]), so in
        /// `FROM (t)`, the name `t` names the table. `starts_list` is true
        /// for the first item of its FROM list. The ON terms and the
        /// arguments of table-valued functions of its list can name the
        /// result aliases `aliases`.
        #[expect(clippy::too_many_arguments)]
        fn rewrite_from_item(
            &mut self,
            select_table: &mut ast::SelectTable,
            starts_list: bool,
            sources: &mut Vec<RenameFromItem>,
            ctes: &ViewCtes,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            changed: &mut bool,
        ) -> Result<()> {
            match from_group(select_table, starts_list) {
                Some(FromGroup::PartOfList) => {
                    let ast::SelectTable::Sub(from, _) = select_table else {
                        unreachable!("only a group in parentheses is a part of the list");
                    };
                    self.rewrite_from_item(
                        &mut from.select,
                        true,
                        sources,
                        ctes,
                        outer_scopes,
                        aliases,
                        changed,
                    )?;
                    for join in &mut from.joins {
                        self.rewrite_join(join, sources, ctes, outer_scopes, aliases, changed)?;
                    }
                }
                Some(FromGroup::OneItem) => {
                    let ast::SelectTable::Sub(from, alias) = select_table else {
                        unreachable!("only a group in parentheses has one item");
                    };
                    // The item takes the alias of the outer group, also when
                    // that group has none.
                    let alias = alias.clone();
                    let mut item: &mut ast::SelectTable = &mut from.select;
                    while from_group(item, false) == Some(FromGroup::OneItem) {
                        let ast::SelectTable::Sub(inner, _) = item else {
                            unreachable!("only a group in parentheses has one item");
                        };
                        item = &mut inner.select;
                    }
                    let mut source = self.rewrite_select_table(
                        item,
                        sources,
                        ctes,
                        outer_scopes,
                        aliases,
                        changed,
                    )?;
                    let table_name = match &*item {
                        ast::SelectTable::Table(name, _, _)
                        | ast::SelectTable::TableCall(name, _, _, _) => {
                            Some(normalize_ident(self.rules(), name.name.as_str()))
                        }
                        _ => None,
                    };
                    source.qualifier = item_qualifier(self.rules(), &alias, table_name.as_deref());
                    sources.push(source);
                }
                Some(FromGroup::Nested) | None => {
                    let source = self.rewrite_select_table(
                        select_table,
                        sources,
                        ctes,
                        outer_scopes,
                        aliases,
                        changed,
                    )?;
                    sources.push(source);
                }
            }
            Ok(())
        }

        /// Rewrites the FROM item `select_table` after the items
        /// `visible_sources` of its list, and returns its source. The
        /// arguments of a table-valued function can name the result aliases
        /// `aliases` of the SELECT of the list. A subquery or a group in
        /// parentheses is a SELECT of its own, which does not see them.
        fn rewrite_select_table(
            &mut self,
            select_table: &mut ast::SelectTable,
            visible_sources: &[RenameFromItem],
            ctes: &ViewCtes,
            outer_scopes: &[&[RenameFromItem]],
            aliases: Option<&RenameFromItem>,
            changed: &mut bool,
        ) -> Result<RenameFromItem> {
            let rules = self.rules();
            match select_table {
                ast::SelectTable::Table(tbl_name, alias, _) => {
                    let table_name_norm = normalize_ident(rules, tbl_name.name.as_str());
                    let written_db = tbl_name
                        .namespace
                        .as_ref()
                        .map(|db| normalize_ident(rules, db.as_str()));
                    // An alias hides the name of the table, as in SQLite: with
                    // `t AS k`, only `k.a` names the column, and `t.a` names a
                    // column of another FROM item `t`.
                    let qualifier = item_qualifier(rules, alias, Some(&table_name_norm));
                    if written_db.is_none() {
                        if let Some(cte) = ctes.items.get(&table_name_norm) {
                            return Ok(RenameFromItem {
                                qualifier,
                                ..cte.clone()
                            });
                        }
                    }
                    let Some(location) = self.locate(written_db.as_deref(), &table_name_norm)
                    else {
                        // A database that the view body cannot read. The
                        // rename does not know the columns of its table.
                        let databases: Vec<String> = written_db.into_iter().collect();
                        let renames_column = self.is_target(&table_name_norm, &databases);
                        return Ok(RenameFromItem {
                            qualifier,
                            renames_column,
                            gains_new_name: renames_column,
                            renames_through_query: false,
                            string_with_new_name: false,
                            natural: false,
                            databases,
                            columns: None,
                            row_id: false,
                            join_info: None,
                            nested: Vec::new(),
                            star: false,
                            renamed_table: ReadsRenamedTable::No,
                        });
                    };
                    let schema = location.schemas.schema();
                    if let Some(view) = schema.get_view(location.namespace, &table_name_norm) {
                        let names = |columns: &[Column]| {
                            columns
                                .iter()
                                .map(|column| column.name.clone())
                                .collect::<Vec<_>>()
                        };
                        // The body of the view gives its columns where the
                        // view is, also for a TEMP view that reads a table of
                        // main, which has none of them in `view.columns`.
                        let before = names(&columns_of_view(
                            location.namespace,
                            &view,
                            location.schemas,
                        )?);
                        let rewritten = if self.quote_fix {
                            None
                        } else {
                            self.rewrite_read_view(&location, &view.sql)?
                        };
                        let (renames_column, gains_new_name) = match rewritten {
                            Some(rewritten) => {
                                let after = names(&rewritten.columns);
                                (
                                    before.len() == after.len()
                                        && takes_new_name(
                                            rules,
                                            &before,
                                            &after,
                                            &self.old_column_norm,
                                        ),
                                    gets_new_name(rules, &before, &after, &self.new_column_norm),
                                )
                            }
                            None => (false, false),
                        };
                        return Ok(RenameFromItem {
                            qualifier,
                            databases: location.databases,
                            columns: Some(normalized_names(rules, &before)),
                            row_id: false,
                            renames_column,
                            gains_new_name,
                            renames_through_query: renames_column,
                            string_with_new_name: false,
                            natural: false,
                            join_info: None,
                            nested: Vec::new(),
                            star: false,
                            renamed_table: ReadsRenamedTable::No,
                        });
                    }
                    let table = schema.get_table(location.namespace, &table_name_norm);
                    let columns = table.as_ref().map(|table| {
                        let names: Vec<String> = table
                            .columns()
                            .iter()
                            .map(|column| column.name.clone())
                            .collect();
                        normalized_names(rules, &names)
                    });
                    let renames_column = self.is_target(&table_name_norm, &location.databases);
                    Ok(RenameFromItem {
                        qualifier,
                        renames_column,
                        gains_new_name: renames_column,
                        renames_through_query: false,
                        string_with_new_name: false,
                        natural: false,
                        databases: location.databases,
                        columns,
                        row_id: table.is_some_and(|table| table.has_rowid()),
                        join_info: None,
                        nested: Vec::new(),
                        star: false,
                        renamed_table: ReadsRenamedTable::No,
                    })
                }
                ast::SelectTable::Select {
                    select,
                    alias,
                    lateral,
                    ..
                } => {
                    let before_cols = self.output_column_names(select, &[], false, ctes)?;
                    // As in SQLite, a subquery in a FROM clause reads the FROM
                    // items of the SELECTs around its SELECT. A LATERAL
                    // subquery also reads the items on its left.
                    let scopes: Vec<&[RenameFromItem]> = if *lateral {
                        std::iter::once(visible_sources)
                            .chain(outer_scopes.iter().copied())
                            .collect()
                    } else {
                        outer_scopes.to_vec()
                    };
                    *changed |= self.rewrite_select(select, &scopes, ctes)?;
                    let after_cols = self.output_column_names(select, &[], true, ctes)?;
                    Ok(self.derived_item(alias, before_cols, &after_cols))
                }
                ast::SelectTable::Sub(from_clause, alias) => {
                    let before_cols = self.column_names_of_from_clause(from_clause, false, ctes)?;
                    let nested =
                        self.rewrite_from_clause(from_clause, ctes, outer_scopes, None, changed)?;
                    let after_cols = self.column_names_of_from_clause(from_clause, true, ctes)?;
                    Ok(RenameFromItem {
                        nested,
                        ..self.derived_item(alias, before_cols, &after_cols)
                    })
                }
                ast::SelectTable::TableCall(name, args, alias, _) => {
                    let arg_scopes = with_alias_scope(aliases, outer_scopes);
                    for arg in args {
                        self.rewrite_expr(arg, visible_sources, &arg_scopes, ctes, changed)?;
                    }
                    // A table-valued function has the columns of its table in
                    // the schema, as `value` of json_each, as the view column
                    // code finds them.
                    let function = normalize_ident(rules, name.name.as_str());
                    let table = self.schemas.schema().get_table(self.namespace, &function);
                    let columns = table.as_ref().map(|table| {
                        let names: Vec<String> = table
                            .columns()
                            .iter()
                            .map(|column| column.name.clone())
                            .collect();
                        normalized_names(rules, &names)
                    });
                    Ok(RenameFromItem {
                        qualifier: item_qualifier(rules, alias, Some(&function)),
                        databases: Vec::new(),
                        columns,
                        row_id: table.is_some_and(|table| table.has_rowid()),
                        renames_column: false,
                        gains_new_name: false,
                        renames_through_query: false,
                        string_with_new_name: false,
                        natural: false,
                        join_info: None,
                        nested: Vec::new(),
                        star: false,
                        renamed_table: ReadsRenamedTable::No,
                    })
                }
            }
        }

        /// Rewrites the SQL of a view at `location` that the view body
        /// reads. A view of another database, such as a view of main that a
        /// TEMP view reads, finds its tables and views in its own database.
        fn rewrite_read_view(
            &mut self,
            location: &ItemLocation,
            view_sql: &str,
        ) -> Result<Option<RewrittenView>> {
            if location.schemas.is_of_temp() == self.schemas.is_of_temp() {
                return self.rewrite_view_sql(view_sql);
            }
            ViewColumnRename {
                dialect: self.dialect,
                schemas: location.schemas,
                namespace: location.namespace,
                local_names: location.databases.clone(),
                target_table_norm: self.target_table_norm.clone(),
                target_database: self.target_database.clone(),
                old_column: self.old_column,
                old_column_norm: self.old_column_norm.clone(),
                new_column: self.new_column,
                new_column_norm: self.new_column_norm.clone(),
                visiting_views: HashSet::default(),
                new_name_checks: NewNameChecks::default(),
                checks_new_names: true,
                double_quoted_strings: self.double_quoted_strings,
                quote_fix: false,
            }
            .rewrite_view_sql(view_sql)
        }

        /// The FROM item of a subquery, a parenthesized FROM clause or a CTE
        /// whose output columns are `before` before the rename and `after`
        /// after it.
        fn derived_item(
            &self,
            alias: &Option<ast::As>,
            before: Vec<String>,
            after: &[String],
        ) -> RenameFromItem {
            let rules = self.rules();
            let renames_column = takes_new_name(rules, &before, after, &self.old_column_norm);
            RenameFromItem {
                qualifier: item_qualifier(rules, alias, None),
                databases: Vec::new(),
                renames_column,
                gains_new_name: gets_new_name(rules, &before, after, &self.new_column_norm),
                renames_through_query: renames_column,
                string_with_new_name: self.quote_fix
                    && names_string_with_new_name(rules, &before, &self.new_column_norm),
                natural: false,
                columns: Some(normalized_names(rules, &subquery_column_names(&before))),
                row_id: false,
                join_info: None,
                nested: Vec::new(),
                star: false,
                renamed_table: ReadsRenamedTable::No,
            }
        }

        fn column_names_of_from_clause(
            &self,
            from_clause: &ast::FromClause,
            apply_rename: bool,
            ctes: &ViewCtes,
        ) -> Result<Vec<String>> {
            self.output_column_names(
                &crate::schema::view::select_star_from(from_clause),
                &[],
                apply_rename,
                ctes,
            )
        }

        /// The names of the output columns of `cte`, a CTE that a SELECT reads
        /// when `is_read`, see [Self::output_column_names]. None for a CTE
        /// that no SELECT reads, when the view code cannot find its columns.
        fn cte_column_names(
            &self,
            cte: &ast::CommonTableExpr,
            apply_rename: bool,
            ctes: &ViewCtes,
            is_read: bool,
        ) -> Result<Vec<String>> {
            match self.output_column_names(&cte.select, &cte.columns, apply_rename, ctes) {
                Err(_) if !is_read => Ok(Vec::new()),
                names => names,
            }
        }

        /// The names of the output columns of `select`; see [Self::output_columns].
        fn output_column_names(
            &self,
            select: &ast::Select,
            explicit: &[ast::IndexedColumn],
            apply_rename: bool,
            ctes: &ViewCtes,
        ) -> Result<Vec<String>> {
            Ok(self
                .output_columns(select, explicit, apply_rename, ctes)?
                .columns
                .into_iter()
                .map(|vc| vc.column.name)
                .collect())
        }

        /// The output columns of `select`, a SELECT that reads the CTEs
        /// `ctes`, named by `explicit` where it has a name. With
        /// `apply_rename`, a column that is the renamed column of the target
        /// table has the new name.
        fn output_columns(
            &self,
            select: &ast::Select,
            explicit: &[ast::IndexedColumn],
            apply_rename: bool,
            ctes: &ViewCtes,
        ) -> Result<ViewColumnSchema> {
            let mut view_columns = if apply_rename {
                let is_target = |table: &ViewTable| {
                    self.is_target(
                        &table.name,
                        &self.table_databases(table.db_name.as_deref(), &table.name),
                    )
                };
                columns_after_rename(
                    self.namespace,
                    select,
                    self.schemas,
                    &ctes.columns,
                    self.old_column,
                    self.new_column,
                    &is_target,
                )?
            } else {
                let mut view_columns = extract_view_columns_with_source_names(
                    self.namespace,
                    select,
                    self.schemas,
                    &ctes.columns,
                )?;
                view_columns.make_names_unique(self.rules());
                view_columns
            };
            view_columns.rename_columns(explicit);
            Ok(view_columns)
        }

        /// The names of the database of the table or view `name`, with the
        /// database qualifier `written_db`, that the view body reads, as
        /// [RenameFromItem::databases] has them.
        fn table_databases(&self, written_db: Option<&str>, name: &str) -> Vec<String> {
            match self.locate(written_db, name) {
                Some(location) => location.databases,
                None => written_db.map(str::to_string).into_iter().collect(),
            }
        }

        /// Where the table or view `name`, with the database qualifier
        /// `written_db`, that the view body reads is. None when `written_db`
        /// names no database that the view body reads, as in a view of main
        /// that names an attached database.
        fn locate(&self, written_db: Option<&str>, name: &str) -> Option<ItemLocation<'a>> {
            let location = self.schemas.locate(self.namespace, written_db, name);
            let databases = match location.other_database {
                Some(database) => vec![database.to_string()],
                None if written_db
                    .is_some_and(|db| !self.local_names.iter().any(|local| local == db)) =>
                {
                    return None
                }
                None => self.local_names.clone(),
            };
            Some(ItemLocation {
                schemas: location.schemas,
                namespace: location.namespace,
                databases,
            })
        }

        /// Whether the table `table_name`, whose database has the names
        /// `databases`, is the target table.
        fn is_target(&self, table_name: &str, databases: &[String]) -> bool {
            same(self.rules(), table_name, &self.target_table_norm)
                && databases.contains(&self.target_database)
        }

        fn rewrite_expr(
            &mut self,
            expr: &mut ast::Expr,
            sources: &[RenameFromItem],
            outer_scopes: &[&[RenameFromItem]],
            ctes: &ViewCtes,
            changed: &mut bool,
        ) -> Result<()> {
            let mut outer_scopes_for_subqueries: Vec<&[RenameFromItem]> =
                Vec::with_capacity(outer_scopes.len() + 1);
            if !sources.is_empty() {
                outer_scopes_for_subqueries.push(sources);
            }
            outer_scopes_for_subqueries.extend_from_slice(outer_scopes);
            walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
                *changed |= self.rewrite_column_ref(e, sources, outer_scopes)?;
                if let ast::Expr::Subquery(select)
                | ast::Expr::Exists(select)
                | ast::Expr::InSelect { rhs: select, .. } = e
                {
                    *changed |= self.rewrite_select(select, &outer_scopes_for_subqueries, ctes)?;
                }
                Ok(WalkControl::Continue)
            })?;
            Ok(())
        }

        /// Gives a reference to the renamed column its new name, and checks
        /// a name of the new name. Returns whether it changed `expr`.
        fn rewrite_column_ref(
            &self,
            expr: &mut ast::Expr,
            sources: &[RenameFromItem],
            outer_scopes: &[&[RenameFromItem]],
        ) -> Result<bool> {
            let rules = self.rules();
            let (database, qualifier, column) = match &*expr {
                ast::Expr::Qualified(ns, col) => (None, Some(ns), col),
                ast::Expr::DoublyQualified(db, ns, col) => (Some(db), Some(ns), col),
                ast::Expr::Id(col) | ast::Expr::Name(col) => (None, None, col),
                _ => return Ok(false),
            };
            let is_old_column = self.is_old_column(column);
            // SQLite does not look the names of some ORDER BY terms up, see
            // [order_by_term_looks_up_names], so the rename checks no name of
            // such a term. But the walk that writes the strings reads them.
            let is_new_column = (self.quote_fix || self.checks_new_names)
                && same(rules, column.as_str(), &self.new_column_norm);
            if !is_old_column && !is_new_column {
                return Ok(false);
            }
            let database = database.map(|db| normalize_ident(rules, db.as_str()));
            let qualifier = qualifier.map(|ns| normalize_ident(rules, ns.as_str()));
            let written = expr.to_string();
            let name = RenamedName {
                database: database.as_deref(),
                qualifier: qualifier.as_deref(),
                written: &written,
            };
            let scopes: Vec<&[RenameFromItem]> = std::iter::once(sources)
                .chain(outer_scopes.iter().copied())
                .collect();
            if self.quote_fix {
                return quote_fix_name(
                    rules,
                    self.dialect.facts().names.row_id_names,
                    &scopes,
                    expr,
                    &self.new_column_norm,
                    &self.new_name_checks,
                );
            }
            if !is_old_column {
                check_name_of_new_column(
                    rules,
                    &scopes,
                    &name,
                    &self.old_column_norm,
                    &self.new_column_norm,
                    &self.new_name_checks,
                )?;
                return Ok(false);
            }
            let found = find_from_item(
                rules,
                scopes.iter().copied(),
                name.database,
                name.qualifier,
                &self.old_column_norm,
            );
            let item = match found {
                FoundFromItem::Item(item) => item,
                FoundFromItem::Ambiguous => {
                    check_merged_name(
                        rules,
                        &scopes,
                        &name,
                        &self.old_column_norm,
                        &self.new_column_norm,
                        &self.new_name_checks,
                    )?;
                    return Ok(false);
                }
                FoundFromItem::NotFound => return Ok(false),
            };
            if !check_renamed_name(
                rules,
                &scopes,
                item,
                &name,
                &self.old_column_norm,
                &self.new_column_norm,
                &self.new_name_checks,
            )? {
                return Ok(false);
            }
            let new_name = ast::Name::exact(self.new_column.to_string());
            match expr {
                ast::Expr::Qualified(_, col) | ast::Expr::DoublyQualified(_, _, col) => {
                    *col = new_name;
                }
                _ => *expr = ast::Expr::Id(new_name),
            }
            Ok(true)
        }

        fn is_old_column(&self, col: &ast::Name) -> bool {
            same(self.rules(), col.as_str(), &self.old_column_norm)
        }

        fn rules(&self) -> &'static dyn IdentRules {
            self.schemas.ident_rules()
        }
    }

    fn columns_equivalent(rules: &dyn IdentRules, left: &[Column], right: &[Column]) -> bool {
        if left.len() != right.len() {
            return false;
        }
        left.iter().zip(right.iter()).all(|(l, r)| {
            let l_name = l.name.as_str();
            let r_name = r.name.as_str();
            same(rules, l_name, r_name)
        })
    }

    /// Whether a column that has the name `old_column_norm` in `before`,
    /// the names of the columns of a FROM item before the rename, has
    /// another name in `after`, the names after it.
    fn takes_new_name(
        rules: &dyn IdentRules,
        before: &[String],
        after: &[String],
        old_column_norm: &str,
    ) -> bool {
        before.iter().zip(after).any(|(before, after)| {
            same(rules, before, old_column_norm) && !same(rules, after, before)
        })
    }
}

pub(crate) use rename_column_view::rewrite_views_in_schemas;
pub use rename_column_view::{rewrite_view_sql_for_column_rename, RewrittenView};

/// The names `names`, normalized, as the columns of a [RenameFromItem].
pub(crate) fn normalized_names(rules: &dyn IdentRules, names: &[String]) -> HashSet<String> {
    names
        .iter()
        .map(|name| normalize_ident(rules, name))
        .collect()
}

/// Whether `message`, the message of an UndefinedColumn error of the rename
/// of the names of a view or a trigger, says that the rename leaves a name
/// or a USING clause without a column, or makes a name or a join ambiguous.
/// SQLite finds these errors when it tests the schema after the rename, so
/// its error names the view or trigger "after rename".
pub(crate) fn is_error_after_rename(message: &str) -> bool {
    [
        "no such column: ",
        "ambiguous column name: ",
        "ambiguous reference to ",
        "cannot join using column ",
    ]
    .iter()
    .any(|prefix| message.starts_with(prefix))
}

/// Rewrite table-qualified column references in a CHECK constraint expression,
/// replacing the table name from `from` to `to`. For example, `t1.a > 0` becomes
/// `t2.a > 0` when renaming t1 to t2. This matches SQLite 3.49.1+ behavior which
/// rewrites qualified refs during ALTER TABLE RENAME instead of rejecting them.
pub(crate) fn rewrite_check_expr_table_refs(
    rules: &dyn IdentRules,
    expr: &mut ast::Expr,
    from: &str,
    to: &str,
) {
    rewrite_expr_table_refs(expr, TableRenameScope::new(rules, from, to));
}

/// Update a column-level REFERENCES <tbl>(col,...) constraint. `row_id_names`
/// are the names that name the row id of the table, see [rename_identifiers].
pub(crate) fn rewrite_column_references_if_needed(
    rules: &dyn IdentRules,
    col: &mut ast::ColumnDefinition,
    table: &str,
    from: &str,
    to: &str,
    row_id_names: &[&str],
) -> Result<()> {
    for cc in &mut col.constraints {
        match &mut cc.constraint {
            ast::ColumnConstraint::ForeignKey { clause, .. } => {
                rewrite_fk_parent_cols_if_self_ref(rules, clause, table, from, to);
            }
            ast::ColumnConstraint::Check { expr, source } => {
                rename_identifiers(rules, expr, from, to, row_id_names);
                // The captured source text no longer matches the rewritten
                // expression.
                *source = None;
            }
            // SQLite reads no row id in a generated column.
            ast::ColumnConstraint::Generated { expr, .. } => {
                rename_identifiers(rules, expr, from, to, &[]);
            }
            _ => {}
        }
    }
    Ok(())
}

/// For a column definition like `parent_id REFERENCES parent(old_col)`, update
/// the referenced parent column names when another table renames
/// `old_col -> new_col`. Returns whether a name changed. When each name that
/// the rewrite replaces is equal to `to` already, the column does not change.
pub(crate) fn rewrite_column_level_fk_parent_columns_if_needed(
    rules: &dyn IdentRules,
    col: &mut ast::ColumnDefinition,
    table: &str,
    from: &str,
    to: &str,
) -> bool {
    // RENAME COLUMN calls this for each column of each other table. A first
    // pass finds whether a name changes, so that the caller does not rewrite
    // a copy of each column and compare it with the column. A name compares
    // by its text, as `Name` does. The first pass and the rewrite find the
    // names with the same rule.
    let changes_a_name = col.constraints.iter().any(|cc| match &cc.constraint {
        ast::ColumnConstraint::ForeignKey { clause, .. } => clause.columns.iter().any(|c| {
            renames_fk_parent_col(rules, &clause.tbl_name, &c.col_name, table, from)
                && c.col_name.as_str() != to
        }),
        _ => false,
    });
    if changes_a_name {
        for cc in &mut col.constraints {
            if let ast::ColumnConstraint::ForeignKey { clause, .. } = &mut cc.constraint {
                rewrite_fk_parent_cols_if_self_ref(rules, clause, table, from, to);
            }
        }
    }
    changes_a_name
}

/// Whether RENAME COLUMN replaces the name `col` of a parent column in a
/// foreign key clause that refers to table `parent`, when it renames column
/// `from` of table `table`.
fn renames_fk_parent_col(
    rules: &dyn IdentRules,
    parent: &ast::Name,
    col: &ast::Name,
    table: &str,
    from: &str,
) -> bool {
    same(rules, parent.as_str(), table) && same(rules, col.as_str(), from)
}

/// If a FK REFERENCES targets `old_tbl`, change it to `new_tbl`
pub(crate) fn rewrite_fk_parent_table_if_needed(
    rules: &dyn IdentRules,
    clause: &mut ast::ForeignKeyClause,
    old_tbl: &str,
    new_tbl: &str,
) -> bool {
    if same(rules, clause.tbl_name.as_str(), old_tbl) {
        clause.tbl_name = ast::Name::exact(new_tbl.to_owned());
        return true;
    }
    false
}

/// For inline REFERENCES tbl in a column definition.
pub(crate) fn rewrite_inline_col_fk_target_if_needed(
    rules: &dyn IdentRules,
    col: &mut ast::ColumnDefinition,
    old_tbl: &str,
    new_tbl: &str,
) -> bool {
    let mut changed = false;
    for cc in &mut col.constraints {
        if let ast::NamedColumnConstraint {
            constraint: ast::ColumnConstraint::ForeignKey { clause, .. },
            ..
        } = cc
        {
            changed |= rewrite_fk_parent_table_if_needed(rules, clause, old_tbl, new_tbl);
        }
    }
    changed
}

/// Renames the table `old_tbl` to `new_tbl` in the WHEN clause and the
/// commands of a trigger. A name without a qualifier is the table only when
/// `unqualified_names_table`, and a qualified name is the table only when
/// its qualifier is one of `table_qualifiers`, the names of the table's
/// database or namespace, or for any qualifier when `table_qualifiers` is
/// None. The table that a command changes, which has no qualifier, is the
/// table only when `unqualified_targets_table`.
///
/// When the old name is `new` or `old`, `row_columns` gives the columns that
/// decide whether a qualifier with that name names the table or the row of
/// the trigger, see [TableRenameScope::column_names_table]. Without them,
/// such a qualifier names the table wherever a FROM item or the table of a
/// command has the old name. `tables` are the tables and views with the old
/// name that the trigger can read, which decide what a column name with the
/// old name as its qualifier names, see [TableRenameScope::table_of_name].
///
/// Returns the error of the first name that the rename breaks, which SQLite
/// finds after the rename and refuses: a column name that keeps the old name
/// while it names the table of a command that gets the new name, as `t.b`
/// in `UPDATE t SET b = 1 WHERE t.b = 1` of a TEMP trigger when the search of
/// `t` finds a TEMP table, or a FROM item of an UPDATE that gets the new name
/// in a database that does not have the table, see
/// [TableRenameScope::rename_update_from_items]. As SQLite's lookupName finds
/// it, such a column name in a subquery of the command names the table of
/// the command too, unless a FROM item of the command or of a subquery around
/// the name has the old name. After the rename, the column name names no
/// table of the command.
#[expect(clippy::too_many_arguments)]
pub(crate) fn rewrite_trigger_table_refs(
    rules: &dyn IdentRules,
    when_clause: Option<&mut ast::Expr>,
    commands: &mut [ast::TriggerCmd],
    old_tbl: &str,
    new_tbl: &str,
    unqualified_names_table: bool,
    unqualified_targets_table: bool,
    table_qualifiers: Option<&[String]>,
    row_columns: Option<TriggerRowColumns<'_>>,
    tables: Option<&TablesWithOldName>,
) -> Option<String> {
    let kept_name = RefCell::new(None);
    let scope = TableRenameScope {
        unqualified_names_table,
        unqualified_targets_table,
        table_qualifiers,
        kept_name: Some(&kept_name),
        tables,
        ..TableRenameScope::new(rules, old_tbl, new_tbl)
    };
    // As SQLite's lookupName finds it, a qualifier `new` or `old` that names
    // no FROM item and no table of the command names the row of the trigger.
    // So when the renamed table has such a name, the qualifier keeps it.
    let names_trigger_row = names_trigger_row(rules, old_tbl);
    let row_columns = row_columns.filter(|_| names_trigger_row);
    // As in SQLite, a trigger has a row `new` on INSERT and UPDATE, and a
    // row `old` on UPDATE and DELETE.
    let has_row = |columns: &TriggerRowColumns| {
        if same(rules, old_tbl, "new") {
            !matches!(columns.event, ast::TriggerEvent::Delete)
        } else {
            !matches!(columns.event, ast::TriggerEvent::Insert)
        }
    };
    let scope = TableRenameScope {
        qualifier_is_table: !names_trigger_row,
        table_columns: row_columns
            .and(tables)
            .and_then(TablesWithOldName::renamed)
            .and_then(|table| table.columns.as_ref()),
        trigger_row_columns: row_columns
            .filter(has_row)
            .and_then(|columns| columns.trigger_table),
        ..scope
    };
    if let Some(when) = when_clause {
        rewrite_expr_table_refs(when, scope);
    }
    for cmd in commands {
        rewrite_trigger_cmd_in_scope(cmd, scope);
    }
    kept_name.into_inner()
}

/// The columns that decide what a qualifier `new` or `old` of a trigger
/// names when the renamed table has that name, see
/// [rewrite_trigger_table_refs]. Names are normalized.
#[derive(Clone, Copy)]
pub(crate) struct TriggerRowColumns<'a> {
    /// The event of the trigger, which decides whether it has a row `new`
    /// and a row `old`.
    pub(crate) event: &'a ast::TriggerEvent,
    /// The names that NEW and OLD read in the table of the trigger: its
    /// columns, and the names of its rowid when it has one. None when they
    /// are not known.
    pub(crate) trigger_table: Option<&'a [String]>,
}

/// Whether `name` is `new` or `old`, which a trigger also gives to its rows.
pub(crate) fn names_trigger_row(rules: &dyn IdentRules, name: &str) -> bool {
    same(rules, name, "new") || same(rules, name, "old")
}

/// Whether `on_table`, the table of the ON clause of a trigger, names the
/// table `old_tbl` that RENAME TO renames. A name without a qualifier names
/// it when `unqualified_names_table`. A qualified name names it when its
/// qualifier is one of `table_qualifiers`, or for any qualifier when
/// `table_qualifiers` is None. The rewrite of the stored row and the change
/// of the schema in memory use this one rule.
pub(crate) fn on_clause_names_renamed_table(
    rules: &dyn IdentRules,
    on_table: &ast::QualifiedName,
    old_tbl: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
) -> bool {
    TableRenameScope {
        unqualified_names_table,
        table_qualifiers,
        ..TableRenameScope::new(rules, old_tbl, old_tbl)
    }
    .renames_table(on_table)
}

fn rewrite_trigger_cmd_in_scope(cmd: &mut ast::TriggerCmd, scope: TableRenameScope) {
    match cmd {
        ast::TriggerCmd::Update {
            tbl_name,
            sets,
            from,
            where_clause,
            ..
        } => {
            let frame = scope.command_frame(tbl_name, from.as_ref());
            let target_scope = scope.inside_command_target(tbl_name);
            scope.rename_command_target(tbl_name);
            let expr_scope = TableRenameScope {
                in_command_expression: true,
                ..from.as_ref().map_or(target_scope, |from| {
                    target_scope.inside_update_from_clause(from)
                })
            }
            .with_frame(&frame);
            for set in sets {
                rewrite_expr_table_refs(&mut set.expr, expr_scope);
            }
            if let Some(ref mut from) = from {
                scope.rename_update_from_items(from);
                rewrite_from_clause_table_refs(from, scope, &frame);
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_expr_table_refs(wc, expr_scope);
            }
        }
        ast::TriggerCmd::Insert {
            tbl_name,
            select,
            upsert,
            ..
        } => {
            let frame = scope.command_frame(tbl_name, None);
            let target_scope = TableRenameScope {
                in_command_expression: true,
                ..scope.inside_command_target(tbl_name)
            }
            .with_frame(&frame);
            scope.rename_command_target(tbl_name);
            rewrite_select_in_scope(select, scope);
            if let Some(ref mut upsert) = upsert {
                rewrite_upsert_table_refs(upsert, target_scope);
            }
        }
        ast::TriggerCmd::Delete {
            tbl_name,
            where_clause,
        } => {
            let frame = scope.command_frame(tbl_name, None);
            let target_scope = TableRenameScope {
                in_command_expression: true,
                ..scope.inside_command_target(tbl_name)
            }
            .with_frame(&frame);
            scope.rename_command_target(tbl_name);
            if let Some(ref mut wc) = where_clause {
                rewrite_expr_table_refs(wc, target_scope);
            }
        }
        ast::TriggerCmd::Select(select) => {
            rewrite_select_in_scope(select, scope);
        }
    }
}

/// How SQLite decides an ORDER BY term that reads the renamed column, see
/// [resolve_order_by_term].
pub(crate) enum OrderByTerm {
    /// The term is the name of an output column whose name the rename does
    /// not change: an output column alias, or a column of a `*` that does
    /// not take the new name. SQLite does not resolve such a term in a FROM
    /// clause, so the rename leaves it alone.
    Kept,
    /// The term is the name of a column of a `*` that takes the new name, and
    /// no column has the name after the rename. The rename gives the term the
    /// new name with [rename_order_by_name], so that the term still names
    /// that column.
    NewName,
    /// The SELECT of the compound at this index, 0 for the first, decides
    /// the term. The rename resolves the term in the FROM clause of that
    /// SELECT.
    Select(usize),
}

/// A FROM item of a SELECT of a view or a trigger, as RENAME COLUMN sees it.
/// The rename of views and the rename of triggers find the item that a
/// column name names with [find_from_item]. Names are normalized.
#[derive(Clone, Debug)]
pub(crate) struct RenameFromItem {
    /// The alias of the item, else the name of its table, view, CTE or
    /// table-valued function. None for a subquery without an alias.
    pub(crate) qualifier: Option<String>,
    /// The names that a database qualifier gives to the database of the
    /// table or view of the item, such as `main`. Empty for a CTE, a subquery
    /// or a table-valued function: as in SQLite's lookupName, a column name
    /// with a database qualifier does not name such an item.
    pub(crate) databases: Vec<String>,
    /// The columns of the item from before the rename. None when the rename
    /// does not know them, as for a table that the schema does not have.
    pub(crate) columns: Option<HashSet<String>>,
    /// Whether the item has a row id that a name such as `oid` can read, as
    /// SQLite's VisibleRowid says: a table with a row id or a virtual table,
    /// also of a table-valued function. A view, a subquery, a CTE and a
    /// WITHOUT ROWID table have none. See [names_row_id_of_item].
    pub(crate) row_id: bool,
    /// Whether the column of the item that has the name of the renamed
    /// column takes the new name: the renamed column itself, or a column of
    /// a view, subquery or CTE that reads it. A name of that column then
    /// takes the new name too.
    pub(crate) renames_column: bool,
    /// Whether the item gets a column with the new name that it did not
    /// have: the column of [Self::renames_column], or a later column with
    /// the name of the renamed column, as the second column of `(SELECT 1 AS
    /// a, v.a FROM v)` when the column `a` of the view `v` takes the new
    /// name. A name of the new name can then name the item, see
    /// [renamed_items].
    pub(crate) gains_new_name: bool,
    /// Whether the item gives the renamed column the new name through a
    /// view, a subquery or a CTE that reads it, and is not the renamed table
    /// itself. SQLite's rename does not change a name of such a column, see
    /// [check_renamed_name].
    pub(crate) renames_through_query: bool,
    /// Whether the item is a subquery or a CTE with a column that is a string
    /// in double quotes with the new name, as `"c"` of `(SELECT "c" FROM u)`
    /// in a rename to `c`. Before that string, the item has the column `c`
    /// ([subquery_column_names]). The walk that writes the strings writes it
    /// in single quotes, and the column then has the name `'c'`, as in
    /// SQLite, which writes no alias. So after that walk, a name that names
    /// the column names no column, see [quote_fix_name].
    pub(crate) string_with_new_name: bool,
    /// Whether a NATURAL join adds the item to its FROM list. The join then
    /// merges the columns that the item shares with the items on its left,
    /// see [Self::set_join].
    pub(crate) natural: bool,
    /// The join that adds the item to its FROM list, see [Self::set_join].
    /// None for the first item of a FROM list, and for an item that no FROM
    /// list has, such as `excluded` of an upsert.
    pub(crate) join_info: Option<JoinInfo>,
    /// For a group of more items in parentheses that its FROM list reads as
    /// one item ([FromGroup::Nested]), the items of the group, as `t` and `w`
    /// of `(t JOIN w ON t.a = w.a)` in `FROM u JOIN (t JOIN w ON t.a = w.a)`.
    /// As in SQLite's lookupName (isNestedFrom), a name with a table
    /// qualifier, as `t.b`, can name such an item. Empty for other items.
    pub(crate) nested: Vec<RenameFromItem>,
    /// For the result aliases of a SELECT ([result_alias_item]): whether the
    /// SELECT has a `*`. SQLite's rename also reads the name of a column of
    /// a `*` as an alias, see [check_renamed_name].
    pub(crate) star: bool,
    /// How the item reads the table that RENAME TO renames, see
    /// [TableRenameScope::table_of_name]. Always [ReadsRenamedTable::No] in
    /// RENAME COLUMN.
    pub(crate) renamed_table: ReadsRenamedTable,
}

/// How a FROM item reads the table that RENAME TO renames, see
/// [RenameFromItem::renamed_table].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadsRenamedTable {
    /// The item does not read the renamed table.
    No,
    /// The search of the name of the item finds the renamed table. A column
    /// name of the item then gets the new name as its qualifier.
    Yes,
    /// The item is the table of a trigger command, or a FROM item of an
    /// UPDATE of a trigger, that SQLite gives the new name by its name,
    /// although the search of its name finds another table. A column name of
    /// the item keeps its qualifier, which then names no table, so SQLite
    /// refuses the rename, see [TableRenameScope::rename_command_target].
    ByNameOnly,
}

/// The tables and views that a view or a trigger can read by the old name
/// of a table that RENAME TO renames, with their columns from before the
/// rename. The rename finds with them the FROM item that a column name with
/// the old name as its qualifier names, see [TableRenameScope::table_of_name].
#[derive(Default)]
pub(crate) struct TablesWithOldName {
    /// The tables and views, in the order in which a name without a database
    /// name finds them: for a TEMP view or trigger, the one of temp, of
    /// main, then of each attached database. For a view or a trigger of
    /// another database, only the renamed table.
    pub(crate) tables: Vec<TableWithOldName>,
    /// The schemas where the SELECTs of the view or the trigger find their
    /// tables and views. None when the caller does not give them.
    pub(crate) schemas: Option<RenameSchemas>,
}

/// The schemas where the SELECTs of a view or a trigger find their tables
/// and views, as they are before the rename, so that RENAME TO knows the
/// columns of the subqueries and the CTEs of the view or the trigger.
pub(crate) struct RenameSchemas {
    /// The normalized name of the database of the view or the trigger.
    database: String,
    /// The schema of that database.
    schema: Arc<Schema>,
    /// For a TEMP view or trigger, the other databases that it reads.
    others: Option<OtherRenameSchemas>,
    /// The columns of the views of temp that the view code reads from their
    /// bodies, see [SourceSchemas::of_temp].
    temp_views: ViewBodyColumns,
}

/// The databases other than temp that a TEMP view or trigger reads, see
/// [SourceSchemas::of_temp].
struct OtherRenameSchemas {
    main: Arc<Schema>,
    /// The attached databases, each with its normalized name, in the order in
    /// which a name without a database name is searched.
    attached: Vec<(String, Arc<Schema>)>,
}

impl RenameSchemas {
    /// The schemas of `connection` for a view or a trigger of the database
    /// `database_id`, whose normalized name is `database`.
    pub(crate) fn of(connection: &crate::Connection, database_id: usize, database: String) -> Self {
        Self {
            database,
            schema: connection.database_schema(database_id),
            others: (database_id == crate::TEMP_DB_ID).then(|| OtherRenameSchemas {
                main: connection.database_schema(crate::MAIN_DB_ID),
                attached: connection.attached_schemas(),
            }),
            temp_views: ViewBodyColumns::default(),
        }
    }

    fn source(&self) -> SourceSchemas<'_> {
        match &self.others {
            Some(others) => SourceSchemas::of_temp(
                &self.schema,
                &others.main,
                &others.attached,
                &self.temp_views,
            ),
            None => SourceSchemas::of(&self.schema),
        }
    }
}

/// A table or view of [TablesWithOldName].
pub(crate) struct TableWithOldName {
    /// The normalized name of its database.
    pub(crate) database: String,
    /// Whether it is the renamed table.
    pub(crate) renamed: bool,
    /// Its normalized column names, for a view those that its body gives.
    /// None when the rename does not know them.
    pub(crate) columns: Option<HashSet<String>>,
    /// Whether it has a row id, see [RenameFromItem::row_id].
    pub(crate) row_id: bool,
}

impl TablesWithOldName {
    /// The renamed table.
    fn renamed(&self) -> Option<&TableWithOldName> {
        self.tables.iter().find(|table| table.renamed)
    }

    /// The table or view that a name with the old name finds, with the
    /// database name `database`, or without one.
    fn found_by(
        &self,
        rules: &dyn IdentRules,
        database: Option<&str>,
    ) -> Option<&TableWithOldName> {
        match database {
            Some(database) => self
                .tables
                .iter()
                .find(|table| same(rules, &table.database, database)),
            None => self.tables.first(),
        }
    }
}

impl RenameFromItem {
    /// Gives the item the join `join`, which adds it to a FROM list after the
    /// items `left`: the type of the join, and the columns that its USING
    /// clause names, or that its NATURAL join finds in the item and in an
    /// item of `left`, as SQLite's sqlite3ProcessJoin finds them.
    /// [find_from_item] reads these columns.
    pub(crate) fn set_join(
        &mut self,
        rules: &dyn IdentRules,
        join: &ast::JoinedSelectTable,
        left: &[RenameFromItem],
    ) {
        let natural = matches!(
            join.operator,
            ast::JoinOperator::TypedJoin(Some(join_type))
                if join_type.contains(ast::JoinType::NATURAL)
        );
        let using = match &join.constraint {
            Some(ast::JoinConstraint::Using(names)) => names
                .iter()
                .map(|name| ast::Name::exact(normalize_ident(rules, name.as_str())))
                .collect(),
            _ if natural => self
                .columns
                .iter()
                .flatten()
                .filter(|column| left.iter().any(|item| item.has_column(column)))
                .map(|column| ast::Name::exact(column.clone()))
                .collect(),
            _ => Vec::new(),
        };
        self.natural = natural;
        self.join_info = Some(JoinInfo {
            join_type: JoinType::from_join_operator(&join.operator),
            using,
            no_reorder: false,
            lateral: false,
        });
    }

    /// Whether a name of the column `column`, with the table qualifier
    /// `qualifier` and the database qualifier `database`, can name this item:
    /// the qualifiers name the item, and the item has the column. A
    /// qualifier names an item whose columns are not known, so that the
    /// rename does not give the name to another item that it may not name.
    /// A bare name does not.
    fn can_name(&self, database: Option<&str>, qualifier: Option<&str>, column: &str) -> bool {
        match qualifier {
            Some(qualifier) => {
                self.is_named(database, qualifier)
                    && self
                        .columns
                        .as_ref()
                        .is_none_or(|columns| columns.contains(column))
            }
            None => self.has_column(column),
        }
    }

    /// Whether `qualifier`, with the database qualifier `database` or none,
    /// names the item, and the rename knows that the item has no column
    /// `column`.
    pub(crate) fn is_named_without_column(
        &self,
        database: Option<&str>,
        qualifier: &str,
        column: &str,
    ) -> bool {
        self.is_named(database, qualifier)
            && self
                .columns
                .as_ref()
                .is_some_and(|columns| !columns.contains(column))
    }

    /// Whether `qualifier` names the item, when the database qualifier
    /// `database` is written before it or None is.
    fn is_named(&self, database: Option<&str>, qualifier: &str) -> bool {
        self.qualifier.as_deref() == Some(qualifier)
            && database.is_none_or(|database| self.databases.iter().any(|name| name == database))
    }

    /// Whether the rename knows that the item has the column `column`.
    fn has_column(&self, column: &str) -> bool {
        self.columns
            .as_ref()
            .is_some_and(|columns| columns.contains(column))
    }

    /// Whether the item has the column `column`, normalized, before the
    /// rename and not after it, see [Self::keeps_column].
    fn loses_column(&self, column: &str) -> bool {
        if self.nested.is_empty() {
            self.renames_column && self.has_column(column)
        } else {
            !self.keeps_column(column) && self.nested.iter().any(|item| item.loses_column(column))
        }
    }

    /// Whether the item has the column `column`, normalized, also after the
    /// rename: it has the column and does not give it the new name. A group
    /// in parentheses ([Self::nested]) keeps the column when one of its items
    /// keeps it, as `w` keeps `c` in `(t JOIN w ON 1)` when `t.c` takes a new
    /// name: the group then still has a column `c`.
    fn keeps_column(&self, column: &str) -> bool {
        if self.nested.is_empty() {
            !self.renames_column && self.has_column(column)
        } else {
            self.nested.iter().any(|item| item.keeps_column(column))
        }
    }

    /// Whether the item gives the renamed column `old_column` the new name
    /// `new_column`, both normalized, which another column of the item
    /// already has, as `(SELECT b AS q, a FROM t)` does in a rename of `a` to
    /// `q`. A name of the renamed column through the item would then name the
    /// other column. SQLite does not rename such a name and refuses the
    /// rename, so Turso refuses it too.
    fn renames_into_used_name(&self, old_column: &str, new_column: &str) -> bool {
        self.renames_column && old_column != new_column && self.has_column(new_column)
    }
}

/// Refuses the rename of the column `old_column`, which is normalized, when
/// a USING clause with the names `names` names that column, and a side of
/// the join then has no column with that name. `items` are the FROM items
/// on the sides of the join: the items on its left, then the joined item.
/// As in SQLite, the rename does not change the names of a USING clause, and
/// sqlite3ProcessJoin needs the column in the joined item and in one item on
/// the left. So the rename fails when the joined item gives the column the
/// new name, or when an item on the left does, and no other item on the left
/// has the column. A group in parentheses still has the column when one of
/// its items keeps it (see [RenameFromItem::keeps_column]). In a CTE that no
/// SELECT reads, it accepts each USING clause, see
/// [NewNameChecks::in_unread_cte].
///
/// A rename that changes only the case of the name, as `a` to `A`, keeps the
/// normalized name `new_column`. The USING clause then still names the
/// column, so SQLite accepts the rename, and so does Turso. `new_column` is
/// None when the walk only checks a trigger after its rename.
pub(crate) fn check_using_columns(
    rules: &dyn IdentRules,
    names: &[ast::Name],
    items: &[RenameFromItem],
    old_column: &str,
    new_column: Option<&str>,
    checks: &NewNameChecks,
) -> Result<()> {
    if new_column == Some(old_column) || checks.in_unread_cte.get() {
        return Ok(());
    }
    let Some(name) = names
        .iter()
        .find(|name| same(rules, name.as_str(), old_column))
    else {
        return Ok(());
    };
    let Some((joined, left)) = items.split_last() else {
        return Ok(());
    };
    if joined.loses_column(old_column)
        || (left.iter().any(|item| item.loses_column(old_column))
            && !left.iter().any(|item| item.keeps_column(old_column)))
    {
        return Err(LimboError::UndefinedColumn(format!(
            "cannot join using column {} - column not present in both tables",
            name.as_str()
        )));
    }
    Ok(())
}

/// Refuses the rename of `old_column` to `new_column`, both normalized, when
/// it makes a column of a USING clause or of a NATURAL join ambiguous in a
/// group in parentheses of `items` that its FROM list reads as one item
/// ([RenameFromItem::nested]). SQLite makes such a group a subquery whose
/// result has each column of such a join as a name without a table name
/// (selectExpander), so the group fails when another table of the group also
/// has the column, as `b` in `FROM l, (x NATURAL JOIN u JOIN t)` when `x` and
/// `t` have `b`, and `u.d` takes the name `b`. In a CTE that no SELECT
/// reads, it accepts each group, see [NewNameChecks::in_unread_cte].
pub(crate) fn check_using_columns_of_groups(
    rules: &dyn IdentRules,
    items: &[RenameFromItem],
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
    if checks.in_unread_cte.get() {
        return Ok(());
    }
    for group in items.iter().filter(|item| !item.nested.is_empty()) {
        let renamed = renamed_items(rules, std::slice::from_ref(group), old_column, new_column);
        let ambiguous_before = ambiguous_join_columns(rules, group);
        if let Some(column) = ambiguous_join_columns(rules, &renamed[0])
            .into_iter()
            .find(|column| !ambiguous_before.contains(column))
        {
            return Err(LimboError::UndefinedColumn(format!(
                "ambiguous column name: {column}"
            )));
        }
        check_using_columns_of_groups(rules, &group.nested, old_column, new_column, checks)?;
    }
    Ok(())
}

/// The columns of the USING clauses and NATURAL joins of `group`, a group in
/// parentheses ([RenameFromItem::nested]), that two tables of the group have
/// without such a join that merges them, see [check_using_columns_of_groups].
fn ambiguous_join_columns(rules: &dyn IdentRules, group: &RenameFromItem) -> Vec<String> {
    group
        .nested
        .iter()
        .filter_map(|item| item.join_info.as_ref())
        .flat_map(|join| join.using.iter())
        .map(|name| name.as_str().to_string())
        .filter(|column| is_ambiguous_in_group(rules, group, column))
        .collect()
}

/// A name that [check_renamed_name] or [check_name_of_new_column] checks.
pub(crate) struct RenamedName<'a> {
    /// The database qualifier of the name, normalized.
    pub(crate) database: Option<&'a str>,
    /// The table qualifier of the name, normalized.
    pub(crate) qualifier: Option<&'a str>,
    /// The name as written, for the error.
    pub(crate) written: &'a str,
}

/// What a rename finds out about the names of one view or trigger, so that
/// it refuses the rename as SQLite does, see [Self::check].
#[derive(Default)]
pub(crate) struct NewNameChecks {
    /// The first name, as written, that the rename changes and SQLite keeps:
    /// a name through a view, a subquery or a CTE, or a term of ORDER BY that
    /// names a column of a `*` (see [OrderByTerm::NewName]).
    name_sqlite_keeps: std::cell::RefCell<Option<String>>,
    /// Whether the view or trigger reads other data after the rename: a name
    /// of the new name that then reads another column (see
    /// [check_name_of_new_column] and [order_by_term_looks_up_names]), a
    /// name that the rename changes and that then reads another FROM item
    /// (see [check_renamed_name]), or a join that then joins on other
    /// columns (see [note_join_changes]).
    reads_other_data: std::cell::Cell<bool>,
    /// Whether the rename is in a CTE that no SELECT reads (see [read_ctes]).
    /// SQLite's test after the rename does not resolve the names of such a
    /// CTE, so the checks then accept each name and note nothing. The rename
    /// still changes the names of such a CTE, as SQLite does.
    in_unread_cte: std::cell::Cell<bool>,
}

impl NewNameChecks {
    /// Refuses the rename when it changes a name that SQLite does not
    /// change, as a name through a view, a subquery or a CTE, and the view
    /// or trigger then reads other data, as `d` in `SELECT (SELECT max(v.a +
    /// d) FROM v) FROM u` when the column `a` of the view `v` takes the name
    /// `d`, so that `d` reads the column of `v`. SQLite refuses such a
    /// rename, because it does not change `v.a`, which then names no column.
    /// When the rename changes no such name, SQLite accepts it, also when the
    /// view or trigger then reads other data, and so does Turso.
    pub(crate) fn check(&self) -> Result<()> {
        match &*self.name_sqlite_keeps.borrow() {
            Some(written) if self.reads_other_data.get() => Err(LimboError::UndefinedColumn(
                format!("no such column: {written}"),
            )),
            _ => Ok(()),
        }
    }

    /// Notes `written`, a name as written that the rename changes and that
    /// SQLite keeps, see [Self::check].
    pub(crate) fn note_name_sqlite_keeps(&self, written: &str) {
        if self.in_unread_cte.get() {
            return;
        }
        self.name_sqlite_keeps
            .borrow_mut()
            .get_or_insert_with(|| written.to_string());
    }

    /// Notes that the view or trigger reads other data after the rename, see
    /// [Self::reads_other_data].
    fn note_reads_other_data(&self) {
        if !self.in_unread_cte.get() {
            self.reads_other_data.set(true);
        }
    }

    /// Starts the rename of the SELECT of a CTE, which a SELECT reads when
    /// `is_read` is true, see [Self::in_unread_cte]. Returns the value to
    /// give to [Self::leave_cte] after that rename.
    pub(crate) fn enter_cte(&self, is_read: bool) -> bool {
        let outer = self.in_unread_cte.get();
        self.in_unread_cte.set(outer || !is_read);
        outer
    }

    /// Ends the rename of the SELECT of a CTE that [Self::enter_cte] started.
    pub(crate) fn leave_cte(&self, outer: bool) {
        self.in_unread_cte.set(outer);
    }
}

/// Refuses to give the new name `new_column` to `name`, a name of the
/// renamed column `old_column` that names `item` among `scopes`: the FROM
/// items of the SELECT of the name, then those of each SELECT around it.
/// Both column names are normalized. SQLite looks each name up again after
/// its rename, and refuses the rename when a name is then ambiguous, so the
/// rename refuses a name that the new name makes ambiguous. SQLite does not
/// change a name of a column of a view, a subquery or a CTE. So for such an
/// item, it refuses each rename that makes the name read another column:
/// when the item has another column with the new name, when a NATURAL join
/// joins the item on the renamed column, which it then no longer does, or on
/// the new name, which it did not do before, or when the new name names
/// another item, as an item of a SELECT inside. `checks` notes such a name
/// that the rename changes, and a name of another item that then names
/// another item, see [NewNameChecks::check]. In a CTE that no SELECT reads,
/// it accepts each name, see [NewNameChecks::in_unread_cte].
///
/// Returns whether the rename changes the name: false when `item` does not
/// rename the column, or for a name that SQLite keeps, see
/// [names_column_merged_in_group].
pub(crate) fn check_renamed_name(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    item: &RenameFromItem,
    name: &RenamedName,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<bool> {
    let no_such_column = || {
        Err(LimboError::UndefinedColumn(format!(
            "no such column: {}",
            name.written
        )))
    };
    if !item.renames_column {
        return Ok(false);
    }
    // The rename checks no name of a CTE that no SELECT reads. A name that
    // SQLite keeps keeps its name there too.
    if checks.in_unread_cte.get() {
        return Ok(
            !(name.qualifier.is_none() && names_column_merged_in_group(rules, item, old_column))
        );
    }
    if item.renames_into_used_name(old_column, new_column) {
        return no_such_column();
    }
    let position = item_position(scopes, item).expect("find_from_item gives an item of the scopes");
    // SQLite makes a group in parentheses that its FROM list reads as one
    // item a subquery, so it keeps a name of the group that names a column
    // that the group merges, see [names_column_merged_in_group].
    if name.qualifier.is_none() && names_column_merged_in_group(rules, item, old_column) {
        return if merged_name_resolves_after_rename(
            rules, scopes, &position, old_column, new_column,
        ) {
            Ok(false)
        } else {
            no_such_column()
        };
    }
    // SQLite's rename does not look into a group in parentheses that its
    // FROM list reads as one item, so it refuses to change a name of an item
    // of such a group, as `t.a` in `FROM x, (t NATURAL JOIN w)`. Such a
    // change could also change the join of the group.
    if position.len() > 2 {
        return no_such_column();
    }
    let renamed = renamed_scopes(rules, scopes, old_column, new_column);
    let renamed_scopes: Vec<&[RenameFromItem]> = renamed.iter().map(Vec::as_slice).collect();
    let (items, index) = items_at(scopes, &position);
    let (renamed_items, _) = items_at(&renamed_scopes, &position);
    if item.renames_through_query
        && (joins_naturally_on(items, index, old_column)
            || joins_naturally_on(renamed_items, index, new_column))
    {
        return no_such_column();
    }
    match find_from_item(
        rules,
        renamed_scopes.iter().copied(),
        name.database,
        name.qualifier,
        new_column,
    ) {
        FoundFromItem::Ambiguous if item.renames_through_query => no_such_column(),
        // A FULL JOIN can merge the renamed column with a column of another
        // item into one value, as `c` in `SELECT c FROM w NATURAL FULL JOIN
        // x` when `c` takes the name of a column of `x`. SQLite changes such
        // a name, which then reads that value.
        FoundFromItem::Ambiguous
            if merged_value_items(
                rules,
                &renamed_scopes,
                name.database,
                name.qualifier,
                new_column,
            )
            .is_some() =>
        {
            checks.note_reads_other_data();
            Ok(true)
        }
        FoundFromItem::Ambiguous => Err(LimboError::UndefinedColumn(format!(
            "ambiguous column name: {new_column}"
        ))),
        FoundFromItem::Item(found)
            if item_position(&renamed_scopes, found).as_ref() != Some(&position) =>
        {
            if item.renames_through_query {
                return no_such_column();
            }
            // SQLite changes such a name, which then reads the other item,
            // as `a` in `(SELECT max(a + d) FROM u)` when `u` has a column
            // `d`. So the rename refuses it only with a name that it changes
            // through a view, a subquery or a CTE, see [NewNameChecks::check].
            checks.note_reads_other_data();
            Ok(true)
        }
        FoundFromItem::Item(_) | FoundFromItem::NotFound => {
            if item.renames_through_query {
                checks.note_name_sqlite_keeps(name.written);
            }
            Ok(true)
        }
    }
}

/// Whether a name of `column`, normalized, without a table name names a
/// column that a NATURAL join or a USING clause of `group`, a group in
/// parentheses that its FROM list reads as one item ([RenameFromItem::nested]),
/// merges from two of its items, as `a` in `FROM x, (t NATURAL JOIN w)
/// WHERE a > 1`. SQLite's rename finds such a name of the group, and no
/// other name of it: in SQLite's rename, only a column of a USING clause of
/// the subquery of such a group has a name that a name matches
/// (isNestedFrom). So SQLite keeps such a name, which names the column of
/// the subquery, and looks it up again after the rename. Turso keeps it too,
/// and refuses the rename when the name then names no column. False for an
/// item that is not a group.
pub(crate) fn names_column_merged_in_group(
    rules: &dyn IdentRules,
    group: &RenameFromItem,
    column: &str,
) -> bool {
    let items = [group.nested.as_slice()];
    group
        .nested
        .iter()
        .filter(|item| item.has_column(column))
        .count()
        > 1
        && (matches!(
            find_from_item(rules, items, None, None, column),
            FoundFromItem::Item(_)
        ) || merged_value_items(rules, &items, None, None, column).is_some())
}

/// Whether a name of `old_column` without a table name, which reads the
/// column that the group in parentheses at `position` of `scopes` merges
/// (see [names_column_merged_in_group]), names a column after the rename of
/// `old_column` to `new_column`. SQLite keeps such a name and looks it up
/// again. The group then gives the name only when it still merges the
/// column. Else the name can name a result alias of the SELECT of the group,
/// also a column of a `*` of it, or a column of a SELECT around it.
fn merged_name_resolves_after_rename(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    position: &[usize],
    old_column: &str,
    new_column: &str,
) -> bool {
    let renamed = renamed_scopes(rules, scopes, old_column, new_column);
    let renamed_scopes: Vec<&[RenameFromItem]> = renamed.iter().map(Vec::as_slice).collect();
    let (items, index) = items_at(&renamed_scopes, position);
    let group = &items[index];
    // The result aliases of the SELECT of the group come right after its FROM
    // items, when the clause of the name sees them, see [with_alias_scope].
    let outer_scopes = &renamed_scopes[position[0] + 1..];
    let star = outer_scopes
        .first()
        .is_some_and(|aliases| aliases.iter().any(|item| item.star));
    names_column_merged_in_group(rules, group, old_column)
        || (star && group.has_column(old_column))
        || matches!(
            find_from_item(rules, outer_scopes.iter().copied(), None, None, old_column),
            FoundFromItem::Item(_)
        )
}

/// Refuses the rename of the column `old_column` to `new_column` when
/// `name`, a name of `old_column` among `scopes`, as [check_renamed_name] has
/// them, names the value that a FULL JOIN merges from the columns of more
/// items, as `c` in `SELECT c FROM u NATURAL FULL JOIN u AS k`, and each of
/// these items gives the column the new name. SQLite's rename does not change
/// such a name, which then names no column, so SQLite refuses the rename. Both
/// column names are normalized. In a CTE that no SELECT reads, it accepts each
/// name, see [NewNameChecks::in_unread_cte].
pub(crate) fn check_merged_name(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    name: &RenamedName,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
    if checks.in_unread_cte.get() {
        return Ok(());
    }
    if merged_value_items(rules, scopes, name.database, name.qualifier, old_column).is_none() {
        return Ok(());
    }
    let renamed = renamed_scopes(rules, scopes, old_column, new_column);
    match find_from_item(
        rules,
        renamed.iter().map(Vec::as_slice),
        name.database,
        name.qualifier,
        old_column,
    ) {
        FoundFromItem::NotFound => Err(LimboError::UndefinedColumn(format!(
            "no such column: {}",
            name.written
        ))),
        FoundFromItem::Item(_) | FoundFromItem::Ambiguous => Ok(()),
    }
}

/// Checks `name`, a name of the column `new_column` among `scopes`, as
/// [check_renamed_name] has them, in a rename of the column `old_column` to
/// `new_column`. Both column names are normalized. SQLite looks each name up
/// again after its rename, and refuses the rename when a name is then
/// ambiguous, as `c` in `SELECT c FROM t, w` when `w` has a column `c` and
/// the column `a` of `t` takes the name `c`. `checks` notes a name that then
/// reads another column: a column of another item, or the column that takes
/// the new name in an item that already has a column with that name, as `q`
/// in `SELECT q FROM (SELECT a, b AS q FROM v)`. See [NewNameChecks::check].
/// In a CTE that no SELECT reads, it accepts each name, see
/// [NewNameChecks::in_unread_cte]. The walk that writes the strings
/// ([quote_fix_name]) comes before, so the name is no string.
pub(crate) fn check_name_of_new_column(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    name: &RenamedName,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
    if checks.in_unread_cte.get() {
        return Ok(());
    }
    let before = find_from_item(
        rules,
        scopes.iter().copied(),
        name.database,
        name.qualifier,
        new_column,
    );
    let renamed = renamed_scopes(rules, scopes, old_column, new_column);
    let renamed_scopes: Vec<&[RenameFromItem]> = renamed.iter().map(Vec::as_slice).collect();
    let after = find_from_item(
        rules,
        renamed_scopes.iter().copied(),
        name.database,
        name.qualifier,
        new_column,
    );
    let merged_before =
        merged_value_items(rules, scopes, name.database, name.qualifier, new_column);
    let merged_after = merged_value_items(
        rules,
        &renamed_scopes,
        name.database,
        name.qualifier,
        new_column,
    );
    let reads_another_column = match (before, after) {
        // A name that was ambiguous before the rename read no column.
        (FoundFromItem::Ambiguous, _) if merged_before.is_none() => false,
        (_, FoundFromItem::NotFound) => false,
        // A FULL JOIN can merge the column that takes the new name with a
        // column of another item into one value, as `f` in `SELECT f FROM w
        // NATURAL FULL JOIN x` when a column of `w` takes the name of the
        // column `f` of `x`. As in SQLite, the name then reads that value.
        (_, FoundFromItem::Ambiguous) if merged_after.is_some() => merged_before != merged_after,
        (_, FoundFromItem::Ambiguous) => {
            return Err(LimboError::UndefinedColumn(format!(
                "ambiguous column name: {}",
                name.written
            )));
        }
        (FoundFromItem::Item(before), FoundFromItem::Item(after)) => {
            // A group in parentheses that its FROM list reads as one item has
            // the columns of the items of the group, so a name without a table
            // name that two of them have is ambiguous, as in SQLite.
            if name.qualifier.is_none()
                && is_ambiguous_in_group(rules, after, new_column)
                && !is_ambiguous_in_group(rules, before, new_column)
            {
                return Err(LimboError::UndefinedColumn(format!(
                    "ambiguous column name: {}",
                    name.written
                )));
            }
            before.renames_into_used_name(old_column, new_column)
                || item_position(scopes, before) != item_position(&renamed_scopes, after)
        }
        (FoundFromItem::NotFound | FoundFromItem::Ambiguous, FoundFromItem::Item(_)) => true,
    };
    if reads_another_column {
        checks.note_reads_other_data();
    }
    Ok(())
}

/// Reads `expr`, a name of a column in `scopes`, in the walk of a view or a
/// trigger that writes the strings with the new name `new_column` in single
/// quotes, before the rename and while double-quoted strings are on. Returns
/// whether it wrote a string.
///
/// Before a RENAME COLUMN, SQLite writes each string in double quotes in
/// single quotes (renameFixQuotes), so that the column with the new name
/// does not read it. Only a string with the new name can take another
/// meaning in the rename, so the walk writes only such a string: a name in
/// double quotes and without a qualifier that names no column of `scopes`
/// and no row id (`row_id_names`, see [names_row_id_of_item]). It does so
/// also when no item of `scopes` would read it after the rename: a view can
/// be a subquery of another view or of a statement whose FROM items have the
/// new name, as `w` in `SELECT (SELECT z FROM w) FROM t`, and a subquery that
/// reads a CTE reads its SELECT in place of the CTE, as in
/// `WITH k AS (SELECT "c" FROM u) SELECT b IN k FROM t`. An item whose
/// columns the rename does not know can have the column, and then the name
/// is no string.
///
/// Another name of the new name that names a string column of a subquery or
/// a CTE ([RenameFromItem::string_with_new_name]), as `c` in
/// `SELECT c FROM (SELECT "c" FROM u)`, names no column after the walk, so
/// the rename fails, as SQLite's rename after renameFixQuotes fails.
///
/// SQLite does not resolve a CTE that no SELECT reads, so the walk keeps
/// each name of such a CTE, see [NewNameChecks::in_unread_cte].
pub(crate) fn quote_fix_name(
    rules: &dyn IdentRules,
    row_id_names: &[&str],
    scopes: &[&[RenameFromItem]],
    expr: &mut ast::Expr,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<bool> {
    let (database, qualifier, column) = match &*expr {
        ast::Expr::Qualified(ns, col) => (None, Some(ns), col),
        ast::Expr::DoublyQualified(db, ns, col) => (Some(db), Some(ns), col),
        ast::Expr::Id(col) | ast::Expr::Name(col) => (None, None, col),
        _ => return Ok(false),
    };
    if checks.in_unread_cte.get() || !same(rules, column.as_str(), new_column) {
        return Ok(false);
    }
    if matches!(expr, ast::Expr::Id(_)) && column.quoted_with('"') {
        let is_string = knows_all_columns(scopes)
            && !names_row_id_of_item(rules, row_id_names, scopes, new_column)
            && matches!(
                find_from_item(rules, scopes.iter().copied(), None, None, new_column),
                FoundFromItem::NotFound
            );
        if is_string {
            *expr = ast::Expr::Literal(ast::Literal::String(column.as_literal()));
        }
        return Ok(is_string);
    }
    let database = database.map(|db| normalize_ident(rules, db.as_str()));
    let qualifier = qualifier.map(|ns| normalize_ident(rules, ns.as_str()));
    match find_from_item(
        rules,
        scopes.iter().copied(),
        database.as_deref(),
        qualifier.as_deref(),
        new_column,
    ) {
        FoundFromItem::Item(item) if item.string_with_new_name => Err(LimboError::UndefinedColumn(
            format!("no such column: {expr}"),
        )),
        _ => Ok(false),
    }
}

/// Whether the rename knows the columns of each item of `scopes`, also of
/// each item of a group in parentheses ([RenameFromItem::nested]).
fn knows_all_columns(scopes: &[&[RenameFromItem]]) -> bool {
    fn knows_columns(item: &RenameFromItem) -> bool {
        item.columns.is_some() && item.nested.iter().all(knows_columns)
    }
    scopes.iter().all(|scope| scope.iter().all(knows_columns))
}

/// Whether `column`, a name without a qualifier, names the row id of an item
/// of `scopes` when no item has a column with that name, as SQLite's
/// lookupName finds it: `row_id_names` are the names of a row id of the
/// dialect, such as `oid`, and an item has a row id ([RenameFromItem::row_id]).
/// Such a name in double quotes is no string, so its rename keeps it.
fn names_row_id_of_item(
    rules: &dyn IdentRules,
    row_id_names: &[&str],
    scopes: &[&[RenameFromItem]],
    column: &str,
) -> bool {
    row_id_names.iter().any(|name| same(rules, name, column))
        && scopes
            .iter()
            .any(|scope| scope.iter().any(|item| item.row_id))
}

/// Writes each name in double quotes of `expr`, outside its subqueries, as a
/// string in single quotes, and returns whether it wrote one. The caller
/// calls it when double-quoted strings are on, for an expression where a
/// name without a qualifier names no column: LIMIT, OFFSET, and the WHEN
/// clause of a trigger outside its subqueries. Such a name is then a string,
/// and before a RENAME COLUMN, SQLite writes each such string in single
/// quotes (renameFixQuotes).
pub(crate) fn write_strings_in_single_quotes(expr: &mut ast::Expr) -> Result<bool> {
    let mut changed = false;
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Id(name) = e {
            if name.quoted_with('"') {
                *e = ast::Expr::Literal(ast::Literal::String(name.as_literal()));
                changed = true;
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(changed)
}

/// Whether one of `names`, the columns of a subquery or a CTE as the view
/// column code names them, is a string in double quotes with the new name
/// `new_column`, which is normalized, see
/// [RenameFromItem::string_with_new_name].
pub(crate) fn names_string_with_new_name(
    rules: &dyn IdentRules,
    names: &[String],
    new_column: &str,
) -> bool {
    names
        .iter()
        .any(|name| is_string_text(name) && same(rules, crate::util::dequote(name), new_column))
}

/// The names that a subquery or a CTE gives its columns, whose names the view
/// column code gives as `names`. That code names a result column without an
/// alias that is a name in double quotes that no FROM item has, which is a
/// string, by its text, as `"c"`. So does SQLite for a view. But SQLite names
/// the columns of a subquery or a CTE before it reads such a name as a string,
/// so the column has the name `c`, and `c` in `SELECT c FROM (SELECT "c" FROM
/// u)` names it.
pub(crate) fn subquery_column_names(names: &[String]) -> Vec<String> {
    names
        .iter()
        .map(|name| {
            if is_string_text(name) {
                crate::util::dequote(name).into_owned()
            } else {
                name.clone()
            }
        })
        .collect()
}

/// Whether `name`, a column name that the view column code gives, is the text
/// of a string in double quotes, as `"c"`, see [subquery_column_names].
fn is_string_text(name: &str) -> bool {
    name.len() > 1 && name.starts_with('"') && name.ends_with('"')
}

/// Whether two items of `item`, a group in parentheses that its FROM list
/// reads as one item ([RenameFromItem::nested]), have the column `column`, so
/// that a name of the column without a table name is ambiguous. A USING
/// clause or a NATURAL join of the group merges such columns, also into one
/// value for a FULL JOIN ([merged_value_items]).
fn is_ambiguous_in_group(rules: &dyn IdentRules, item: &RenameFromItem, column: &str) -> bool {
    let group = [item.nested.as_slice()];
    matches!(
        find_from_item(rules, group, None, None, column),
        FoundFromItem::Ambiguous
    ) && merged_value_items(rules, &group, None, None, column).is_none()
}

/// The items of each scope of `scopes` after the rename of `old_column` to
/// `new_column`, see [renamed_items].
fn renamed_scopes(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    old_column: &str,
    new_column: &str,
) -> Vec<Vec<RenameFromItem>> {
    scopes
        .iter()
        .map(|scope| renamed_items(rules, scope, old_column, new_column))
        .collect()
}

/// Whether SQLite looks the names of the ORDER BY term `term` of a SELECT
/// with `body` and the FROM items `items` up among the FROM items, as it
/// looks up the names of a WHERE clause. A term that is the name of an
/// output column names that column (resolveAsName): the alias of a result
/// column, as `c` in `SELECT w.c AS c FROM t, w ORDER BY c`, or a column of
/// a `*`, as `c` in `SELECT * FROM u, t ORDER BY c`. In a compound, SQLite
/// tries the term in each SELECT, and a lookup that fails only makes the
/// term match no column of that SELECT (resolveCompoundOrderBy).
///
/// After the rename of `old_column` to `new_column`, both normalized, a term
/// of the new name can name another output column: a column of a `*` that
/// takes the new name and comes first, as `c` of `t` in `SELECT * FROM t, u
/// ORDER BY c`, or such a column when the term named no output column
/// before. `checks` notes such a term, see [NewNameChecks::check].
pub(crate) fn order_by_term_looks_up_names(
    rules: &dyn IdentRules,
    body: &ast::SelectBody,
    items: &[RenameFromItem],
    term: &ast::Expr,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> bool {
    if !body.compounds.is_empty() {
        return false;
    }
    let (ast::OneSelect::Select { columns, .. }, ast::Expr::Id(name) | ast::Expr::Name(name)) =
        (&body.select, skip_parens_and_collate(term))
    else {
        return true;
    };
    let name = normalize_ident(rules, name.as_str());
    let before = output_column_named(rules, columns, items, &name);
    if !same(rules, &name, new_column) {
        return before.is_none();
    }
    let renamed = renamed_items(rules, items, old_column, new_column);
    let after = output_column_named(rules, columns, &renamed, &name);
    // An item that already has a column with the new name then has two.
    let names_used_name = before.is_some_and(|(_, item)| {
        item.is_some_and(|item| items[item].renames_into_used_name(old_column, new_column))
    });
    if after != before || names_used_name {
        checks.note_reads_other_data();
    }
    before.is_none() && after.is_none()
}

/// Whether the walk that writes the strings of the rename of `old_column` to
/// `new_column`, both normalized, while double-quoted strings are on, writes
/// `term`, an ORDER BY term of a compound SELECT with `body`, as a string in
/// single quotes. `scopes` has the FROM items of each SELECT of `body`, as
/// [resolve_order_by_term] has them, and `row_id_names` are the names of a
/// row id of the dialect.
///
/// SQLite tries the term in each SELECT of the compound, without the FROM
/// items of the SELECTs around the compound (resolveCompoundOrderBy). So a
/// name in double quotes that no SELECT has as an output column, and that
/// no FROM item of a SELECT has, is a string in each SELECT, and it matches
/// a result column that is the same string. Before the rename, SQLite writes
/// such a string with single quotes (renameFixQuotes). The rename does so
/// for such a term with the new name when a FROM item of a SELECT takes the
/// new name, so that the term stays a string there and matches the same
/// result column, as `"c"` in `SELECT "c" FROM t UNION SELECT 'a' ORDER BY
/// "c"` when the column `b` of `t` takes the name `c`. A name of the row id
/// of a FROM item is no string, as `"rowid"` in `SELECT "rowid" FROM t UNION
/// SELECT 'a' ORDER BY "rowid"`, see [names_row_id_of_item].
pub(crate) fn compound_order_by_term_is_string(
    rules: &dyn IdentRules,
    body: &ast::SelectBody,
    scopes: &[Option<Vec<RenameFromItem>>],
    term: &ast::Expr,
    old_column: &str,
    new_column: &str,
    row_id_names: &[&str],
) -> bool {
    if body.compounds.is_empty() {
        return false;
    }
    let ast::Expr::Id(name) = skip_parens_and_collate(term) else {
        return false;
    };
    if !name.quoted_with('"') || !same(rules, name.as_str(), new_column) {
        return false;
    }
    let names_a_column_before = one_selects(body).zip(scopes).any(|(one_select, scope)| {
        let items = scope.as_deref().unwrap_or_default();
        let names_output_column = match one_select {
            ast::OneSelect::Select { columns, .. } => {
                output_column_named(rules, columns, items, new_column).is_some()
            }
            ast::OneSelect::Values(_) => false,
        };
        names_output_column
            || !knows_all_columns(&[items])
            || !matches!(
                find_from_item(rules, [items], None, None, new_column),
                FoundFromItem::NotFound
            )
            || names_row_id_of_item(rules, row_id_names, &[items], new_column)
    });
    !names_a_column_before
        && scopes.iter().any(|scope| {
            let items = scope.as_deref().unwrap_or_default();
            let renamed = renamed_items(rules, items, old_column, new_column);
            !matches!(
                find_from_item(rules, [renamed.as_slice()], None, None, new_column),
                FoundFromItem::NotFound
            )
        })
}

/// Where `item` is among `scopes`: the index of its scope, the index of the
/// item in the scope, and for an item of a group in parentheses
/// ([RenameFromItem::nested]), the index of the item in the group, and so on
/// for a group in a group. None when no scope holds `item` itself.
fn item_position(scopes: &[&[RenameFromItem]], item: &RenameFromItem) -> Option<Vec<usize>> {
    scopes.iter().enumerate().find_map(|(scope_index, scope)| {
        position_in_items(scope, item).map(|mut path| {
            path.insert(0, scope_index);
            path
        })
    })
}

/// Where `item` is among `items` and the items of the groups in parentheses
/// among them, as [item_position] gives it without the index of the scope.
fn position_in_items(items: &[RenameFromItem], item: &RenameFromItem) -> Option<Vec<usize>> {
    items.iter().enumerate().find_map(|(index, candidate)| {
        if std::ptr::eq(candidate, item) {
            return Some(vec![index]);
        }
        position_in_items(&candidate.nested, item).map(|mut path| {
            path.insert(0, index);
            path
        })
    })
}

/// The items of the FROM list or of the group in parentheses that has the
/// item at `position` among `scopes` ([item_position]), and the index of the
/// item among them.
fn items_at<'a>(
    scopes: &[&'a [RenameFromItem]],
    position: &[usize],
) -> (&'a [RenameFromItem], usize) {
    let (scope, path) = position
        .split_first()
        .expect("a position starts with the index of a scope");
    let (index, groups) = path
        .split_last()
        .expect("a position ends with the index of an item");
    let items = groups.iter().fold(scopes[*scope], |items, group| {
        items[*group].nested.as_slice()
    });
    (items, *index)
}

/// Whether a NATURAL join of `scope` joins its item `index` on the column
/// `column`: the NATURAL join that adds the item, or one that adds an item
/// on its right.
fn joins_naturally_on(scope: &[RenameFromItem], index: usize, column: &str) -> bool {
    scope[index..].iter().any(|item| {
        item.natural
            && item
                .join_info
                .as_ref()
                .is_some_and(|join| join.using.iter().any(|name| name.as_str() == column))
    })
}

/// Notes in `checks` a join of `items`, the FROM items of one FROM list,
/// that joins on other data after the rename of `old_column` to
/// `new_column`, both normalized: a NATURAL join that then joins on other
/// columns, as `v NATURAL JOIN u` when `u` has a column with the new name
/// and the column of the view `v` takes it, or a USING or NATURAL join that
/// then takes a column from another item on its left, as `v, u JOIN w USING
/// (c)` when the column of `v` takes the name `c`. As sqlite3ProcessJoin
/// does, a join takes such a column from the first item on its left that
/// has it, see [left_using_column_sources]. SQLite does not change a join,
/// which then joins on this other data. It refuses the rename only when it
/// also changes a name that SQLite does not change, see
/// [NewNameChecks::check].
///
/// Returns an error when the rename makes the column of a join ambiguous:
/// with a RIGHT or FULL join, two items on the left of the join have the
/// column and one of them does not merge it, as `u` and `x` in `u JOIN x ON
/// 1 FULL JOIN w USING (b)` when the column of `u` takes the name `b`. SQLite
/// does not change the join, which then fails, so SQLite refuses the rename
/// with this error. In a CTE that no SELECT reads, it returns no error, see
/// [NewNameChecks::in_unread_cte].
pub(crate) fn note_join_changes(
    rules: &dyn IdentRules,
    items: &[RenameFromItem],
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
    if !items.iter().any(|item| {
        item.natural
            || item
                .join_info
                .as_ref()
                .is_some_and(|join| !join.using.is_empty())
    }) {
        return Ok(());
    }
    let join_columns = |item: &RenameFromItem| -> HashSet<String> {
        item.join_info
            .iter()
            .flat_map(|join| join.using.iter())
            .map(|name| name.as_str().to_string())
            .collect()
    };
    let renamed = renamed_items(rules, items, old_column, new_column);
    let has_right_or_full_join = items.iter().any(|item| {
        item.join_info.as_ref().is_some_and(|join| {
            matches!(join.join_type, JoinType::RightOuter | JoinType::FullOuter)
        })
    });
    // The items on the left of the item `index` that the join of that item
    // takes the column `column` from. None for an ambiguous join.
    let left_sources = |items: &[RenameFromItem], index: usize, column: &str| {
        left_using_column_sources(
            rules,
            &items[..index],
            column,
            has_right_or_full_join,
            |item: &RenameFromItem| item.join_info.as_ref(),
            |item: &RenameFromItem| item.has_column(column).then_some(0),
        )
        .ok()
        .map(|found| found.iter().map(|(source, _)| *source).collect::<Vec<_>>())
    };
    for (index, (before, after)) in items.iter().zip(&renamed).enumerate() {
        let (Some(join_before), Some(join_after)) = (&before.join_info, &after.join_info) else {
            continue;
        };
        if before.natural && join_columns(before) != join_columns(after) {
            checks.note_reads_other_data();
        }
        // [renamed_items] gives a USING clause its names in order, and a
        // NATURAL join the columns that it joins on after the rename.
        for (position, name_after) in join_after.using.iter().enumerate() {
            let name_before = if before.natural {
                join_before
                    .using
                    .iter()
                    .find(|name| name.as_str() == name_after.as_str())
            } else {
                join_before.using.get(position)
            };
            let sources_after = left_sources(&renamed, index, name_after.as_str());
            let sources_before =
                name_before.map(|name_before| left_sources(items, index, name_before.as_str()));
            match (sources_before, sources_after) {
                // The join was already ambiguous before the rename.
                (Some(None), None) => {}
                (_, None) => {
                    if !checks.in_unread_cte.get() {
                        return Err(LimboError::UndefinedColumn(format!(
                            "ambiguous reference to {} in USING()",
                            name_after.as_str()
                        )));
                    }
                }
                // A NATURAL join that joins on the column only after the
                // rename joins on other columns, which the check above notes.
                (None, Some(_)) => {}
                (Some(sources_before), sources_after) => {
                    if sources_before != sources_after {
                        checks.note_reads_other_data();
                    }
                }
            }
        }
    }
    Ok(())
}

/// The items of `scope` after the rename of `old_column` to `new_column`,
/// both normalized: an item that gives the column the new name has it with
/// that name, and a NATURAL join merges the columns that its item then
/// shares with the items on its left. As in SQLite, the rename does not
/// change the names of a USING clause, so they stay here. Only when the
/// joined item gives the column of its USING clause the new name, which
/// [check_using_columns] refuses, does the clause name the column with the
/// new name here, so that no other check refuses the rename first with
/// another error.
fn renamed_items(
    rules: &dyn IdentRules,
    scope: &[RenameFromItem],
    old_column: &str,
    new_column: &str,
) -> Vec<RenameFromItem> {
    let loses_column: Vec<bool> = scope
        .iter()
        .map(|item| item.loses_column(old_column))
        .collect();
    let mut items: Vec<RenameFromItem> = scope.to_vec();
    for item in &mut items {
        let renames_column = item.renames_column && item.has_column(old_column);
        // A group in parentheses still has the column when another of its
        // items keeps it.
        let keeps_column = item.keeps_column(old_column);
        if renames_column || item.gains_new_name {
            if let Some(columns) = &mut item.columns {
                if renames_column && !keeps_column {
                    columns.remove(old_column);
                }
                columns.insert(new_column.to_string());
            }
        }
        item.nested = renamed_items(rules, &item.nested, old_column, new_column);
    }
    for (index, item_loses_column) in loses_column.into_iter().enumerate() {
        let (left, right) = items.split_at_mut(index);
        let RenameFromItem {
            columns,
            natural,
            join_info: Some(join),
            ..
        } = &mut right[0]
        else {
            continue;
        };
        if *natural {
            join.using = columns
                .iter()
                .flatten()
                .filter(|column| left.iter().any(|left| left.has_column(column)))
                .map(|column| ast::Name::exact(normalize_ident(rules, column)))
                .collect();
        } else if item_loses_column {
            for name in &mut join.using {
                if name.as_str() == old_column {
                    *name = ast::Name::exact(new_column.to_string());
                }
            }
        }
    }
    items
}

/// The name that qualifies the columns of a FROM item with the alias
/// `alias`: the alias, or else `name`, the normalized name of the table,
/// view or table-valued function that the item reads. As in SQLite, an
/// alias hides the name of the table: with `t AS k`, `t.a` does not name a
/// column of the item.
pub(crate) fn item_qualifier(
    rules: &dyn IdentRules,
    alias: &Option<ast::As>,
    name: Option<&str>,
) -> Option<String> {
    alias
        .as_ref()
        .map(|alias| normalize_ident(rules, alias.name().as_str()))
        .or_else(|| name.map(str::to_string))
}

/// What a column name names among the FROM items in scope, see
/// [find_from_item].
pub(crate) enum FoundFromItem<'a> {
    /// The FROM item that the name names.
    Item(&'a RenameFromItem),
    /// The name names no single FROM item: two items of one SELECT have the
    /// column, and no USING clause or NATURAL join merges them, so SQLite
    /// refuses the name. Or a FULL JOIN merges the columns of two items into
    /// one value, which SQLite's rename does not change.
    Ambiguous,
    /// No FROM item in scope has the column.
    NotFound,
}

/// What a name of the column `column`, with the table qualifier `qualifier`
/// and the database qualifier `database`, names in `scopes`: the FROM items
/// of the SELECT of the name, then those of each SELECT around it. As
/// SQLite's lookupName finds a name, the first SELECT with an item that the
/// name can name decides. So an item hides the same name of an outer SELECT
/// only for the columns that the item has. In one SELECT, the planner's rule
/// for the column that a USING clause or a NATURAL join merges decides
/// between the items that have the column ([unqualified_column_sources]):
/// the name names the leftmost item, or the rightmost for a RIGHT JOIN.
/// Names are normalized.
///
/// A name with a table qualifier that names no such item can name an item of
/// a group in parentheses ([RenameFromItem::nested]), as `t.b` in `FROM u
/// JOIN (t JOIN w ON t.a = w.a)`, which the statement reads when it runs
/// (isNestedFrom). SQLite's rename does not look into such a group: it
/// changes a name that an item around the group can name, and refuses the
/// rename when no item can. So the rename looks into the groups only then.
pub(crate) fn find_from_item<'a>(
    rules: &dyn IdentRules,
    scopes: impl IntoIterator<Item = &'a [RenameFromItem]>,
    database: Option<&str>,
    qualifier: Option<&str>,
    column: &str,
) -> FoundFromItem<'a> {
    let scopes: Vec<&'a [RenameFromItem]> = scopes.into_iter().collect();
    if let Some((scope, found)) =
        first_column_sources(rules, scopes.iter().copied(), database, qualifier, column)
    {
        return match found.sources.as_slice() {
            &[(index, _)] if !found.ambiguous => FoundFromItem::Item(&scope[index]),
            _ => FoundFromItem::Ambiguous,
        };
    }
    if qualifier.is_some() {
        for scope in &scopes {
            let mut in_groups = scope
                .iter()
                .map(|item| {
                    find_from_item(
                        rules,
                        std::iter::once(item.nested.as_slice()),
                        database,
                        qualifier,
                        column,
                    )
                })
                .filter(|found| !matches!(found, FoundFromItem::NotFound));
            match (in_groups.next(), in_groups.next()) {
                (None, _) => {}
                (Some(found), None) => return found,
                (Some(_), Some(_)) => return FoundFromItem::Ambiguous,
            }
        }
    }
    FoundFromItem::NotFound
}

/// The first scope of `scopes` where a name of the column `column`, with the
/// table qualifier `qualifier` and the database qualifier `database`, names an
/// item, and what it names there, see [find_from_item]: the qualifiers choose
/// the items first, as in lookupName, and the rule of the merged columns
/// decides between them. None when no scope has such an item.
fn first_column_sources<'a>(
    rules: &dyn IdentRules,
    scopes: impl IntoIterator<Item = &'a [RenameFromItem]>,
    database: Option<&str>,
    qualifier: Option<&str>,
    column: &str,
) -> Option<(&'a [RenameFromItem], UnqualifiedColumnSources)> {
    scopes.into_iter().find_map(|scope| {
        let found = unqualified_column_sources(
            rules,
            scope,
            column,
            |item| item.join_info.as_ref(),
            |item| {
                if item.can_name(database, qualifier, column) {
                    ColumnLookup::Found(0)
                } else {
                    ColumnLookup::Missing
                }
            },
        );
        (found.ambiguous || !found.sources.is_empty()).then_some((scope, found))
    })
}

/// The FROM items whose columns a FULL JOIN merges into the value that a
/// name of the column `column`, with the table qualifier `qualifier` and the
/// database qualifier `database`, names in `scopes`, as `c` in `SELECT c FROM
/// u NATURAL FULL JOIN u AS k`: their indexes in the first scope that has the
/// column. None when the name names no such value, see [find_from_item].
fn merged_value_items(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    database: Option<&str>,
    qualifier: Option<&str>,
    column: &str,
) -> Option<Vec<usize>> {
    let (_, found) =
        first_column_sources(rules, scopes.iter().copied(), database, qualifier, column)?;
    (!found.ambiguous && found.sources.len() > 1)
        .then(|| found.sources.iter().map(|&(index, _)| index).collect())
}

/// The result aliases of a SELECT with the result columns `columns`, as one
/// FROM item without a name, or None when the SELECT gives no alias and has
/// no `*`. As in
/// SQLite's lookupName, a bare name in a clause after the result columns
/// that no FROM item of its SELECT has names such an alias, before the FROM
/// items of the SELECTs around it. These clauses are WHERE, GROUP BY,
/// HAVING, ORDER BY, a WINDOW clause, an ON term, which SQLite reads as a
/// part of WHERE, and an argument of a table-valued function. A subquery in
/// such a clause sees the aliases too. So the item is a scope of its own,
/// after the FROM items of its SELECT, see [with_alias_scope]. The rename
/// does not change an alias.
pub(crate) fn result_alias_item(
    rules: &dyn IdentRules,
    columns: &[ast::ResultColumn],
) -> Option<RenameFromItem> {
    let aliases: HashSet<String> = columns
        .iter()
        .filter_map(|column| match column {
            ast::ResultColumn::Expr(_, Some(alias)) if alias.is_explicit() => {
                Some(normalize_ident(rules, alias.name().as_str()))
            }
            _ => None,
        })
        .collect();
    let star = columns
        .iter()
        .any(|column| matches!(column, ast::ResultColumn::Star));
    (!aliases.is_empty() || star).then(|| RenameFromItem {
        qualifier: None,
        databases: Vec::new(),
        columns: Some(aliases),
        row_id: false,
        renames_column: false,
        gains_new_name: false,
        renames_through_query: false,
        string_with_new_name: false,
        natural: false,
        join_info: None,
        nested: Vec::new(),
        star,
        renamed_table: ReadsRenamedTable::No,
    })
}

/// `outer_scopes`, the scopes of the SELECTs around a SELECT, with the scope
/// of `aliases`, the result aliases of the SELECT, before them, for a clause
/// of the SELECT where a name can name an alias, see [result_alias_item].
fn with_alias_scope<'a>(
    aliases: Option<&'a RenameFromItem>,
    outer_scopes: &[&'a [RenameFromItem]],
) -> Vec<&'a [RenameFromItem]> {
    aliases
        .map(std::slice::from_ref)
        .into_iter()
        .chain(outer_scopes.iter().copied())
        .collect()
}

/// How SQLite decides the ORDER BY term `term` of a SELECT with `body`, when
/// the term reads a column named `old_col`. `scopes` has the FROM items of
/// each SELECT of `body`, in order, or None for a VALUES. `body` must have
/// the result columns from before the rename. Returns None when the term
/// does not read `old_col`, or when no SELECT decides it.
///
/// SQLite tries the SELECTs of a compound from left to right
/// (resolveCompoundOrderBy in resolve.c), and the first SELECT that resolves
/// the term decides it. A term that is a bare name first matches the name of
/// an output column (resolveAsName): an output column alias, or a column of
/// a `*`. Else the term matches a result column that is the same expression
/// (sqlite3ExprCompare) when the names of both resolve in the FROM clause of
/// the SELECT. A SELECT that is not a compound decides its ORDER BY terms in
/// the same way.
///
/// SQLite does not change a term that names a column of a `*`, so after the
/// rename, such a term can sort by another column, or SQLite refuses the
/// rename. When the column of the `*` takes the new name, as the renamed
/// column does, or a column of a view or subquery that reads it, and no
/// column has the name after the rename, Turso changes the term with the
/// column, so that the term still sorts by the same column. When a column
/// still has the name, Turso keeps the term, as SQLite does.
pub(crate) fn resolve_order_by_term(
    rules: &dyn IdentRules,
    body: &ast::SelectBody,
    scopes: &[Option<Vec<RenameFromItem>>],
    term: &ast::Expr,
    old_col: &str,
) -> Option<OrderByTerm> {
    if !crate::util::check_expr_references_column(term, old_col) {
        return None;
    }
    let term = skip_parens_and_collate(term);
    let decision = one_selects(body).zip(scopes).enumerate().find_map(
        |(index, (one_select, scope))| match (one_select, scope) {
            (ast::OneSelect::Select { columns, .. }, Some(scope)) => {
                resolve_order_by_term_in(rules, index, columns, scope, term)
            }
            _ => None,
        },
    )?;
    // SQLite keeps the term, and accepts the rename when the term still
    // names a column after it. Turso then keeps the term too.
    if let (OrderByTerm::NewName, ast::Expr::Id(name) | ast::Expr::Name(name)) = (&decision, term) {
        if name_resolves_after_rename(rules, body, scopes, &normalize_ident(rules, name.as_str())) {
            return Some(OrderByTerm::Kept);
        }
    }
    Some(decision)
}

/// Whether, after the rename, the name `name` still names an output column
/// of a SELECT of `body`, or for a SELECT that is not a compound, a column of
/// its FROM items. Columns that take the new name no longer count. `scopes`
/// has the FROM items of each SELECT of `body`, as [resolve_order_by_term]
/// has them.
fn name_resolves_after_rename(
    rules: &dyn IdentRules,
    body: &ast::SelectBody,
    scopes: &[Option<Vec<RenameFromItem>>],
    name: &str,
) -> bool {
    let compound = !body.compounds.is_empty();
    one_selects(body).zip(scopes).any(|(one_select, scope)| {
        let (ast::OneSelect::Select { columns, .. }, Some(scope)) = (one_select, scope) else {
            return false;
        };
        // A FROM item, or the one that `qualifier` names, whose column
        // of the name keeps the name, also a group in parentheses with
        // another item that keeps it.
        let keeps_name = |qualifier: Option<&ast::Name>| {
            let qualifier = qualifier.map(|qualifier| normalize_ident(rules, qualifier.as_str()));
            scope.iter().any(|item| {
                qualifier
                    .as_deref()
                    .is_none_or(|qualifier| item.is_named(None, qualifier))
                    && item.keeps_column(name)
            })
        };
        let output_has_name = columns.iter().any(|column| match column {
            ast::ResultColumn::Expr(_, Some(alias)) if alias.is_explicit() => {
                same(rules, alias.name().as_str(), name)
            }
            // A compound term matches a result column that is the same
            // column of a FROM item.
            ast::ResultColumn::Expr(expr, _) => {
                compound
                    && match skip_parens_and_collate(expr) {
                        ast::Expr::Id(column) | ast::Expr::Name(column) => {
                            same(rules, column.as_str(), name) && keeps_name(None)
                        }
                        ast::Expr::Qualified(qualifier, column) => {
                            same(rules, column.as_str(), name) && keeps_name(Some(qualifier))
                        }
                        _ => false,
                    }
            }
            ast::ResultColumn::Star => keeps_name(None),
            ast::ResultColumn::TableStar(qualifier) => keeps_name(Some(qualifier)),
        });
        output_has_name || (!compound && keeps_name(None))
    })
}

/// The new text and the new SELECT of the view `view` after the table
/// `normalized_from` gets the name `to`, or None when the view does not
/// name the table. `unqualified_names_table` says whether a name without a
/// qualifier names the table, and `table_qualifiers` are the qualifiers
/// that name the table's database or namespace, or None for any qualifier.
/// `tables` are the tables and views with the old name that the view can
/// read, see [TableRenameScope::table_of_name].
pub(crate) fn rewrite_view_for_table_rename(
    rules: &dyn IdentRules,
    view: ast::Stmt,
    normalized_from: &str,
    to: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
    tables: Option<&TablesWithOldName>,
) -> Option<(String, ast::Select)> {
    let ast::Stmt::CreateView {
        temporary,
        if_not_exists,
        view_name,
        columns,
        mut select,
    } = view
    else {
        panic!("rewrite_view_for_table_rename called with a statement that is not CREATE VIEW");
    };
    let old_select = select.clone();
    rewrite_select_namespace_table_refs(
        rules,
        &mut select,
        normalized_from,
        to,
        unqualified_names_table,
        table_qualifiers,
        tables,
    );
    if select == old_select {
        return None;
    }
    let new_sql = ast::Stmt::CreateView {
        temporary,
        if_not_exists,
        view_name,
        columns,
        select: select.clone(),
    }
    .to_string();
    Some((new_sql, select))
}

/// The qualifiers that name the renamed table in the ON clause of a trigger
/// of the table's database, for [on_clause_names_renamed_table]. As in
/// SQLite, a trigger of main or of an attached database is on a table of
/// its own database, whatever qualifier its ON clause has. The ON clause of
/// a TEMP trigger, `in_temp`, names the table only with one of
/// `qualifiers`, or without a qualifier.
pub(crate) fn on_clause_qualifiers(
    in_temp: bool,
    qualifiers: Option<&[String]>,
) -> Option<&[String]> {
    if in_temp {
        qualifiers
    } else {
        None
    }
}

/// The qualifiers that name the table of `namespace`, a namespace of the
/// database `database_name`, in the body of a view or trigger, or None when
/// any qualifier names it. In a database with namespaces, the qualifier
/// must name the namespace. Without namespaces, a view or trigger of main
/// or of an attached database reads only its own database, so any
/// qualifier names its table, also `main.t` in a file that is attached as
/// `aux`. A TEMP view or trigger, `in_temp`, can read a table of another
/// database with the name of the renamed table, as `main.t`, so there only
/// the name of the table's database names the table.
pub(crate) fn table_qualifiers(
    schema: &Schema,
    namespace: NamespaceId,
    database_name: &str,
    in_temp: bool,
) -> Option<Vec<String>> {
    if !schema.supports_namespaces() {
        return in_temp.then(|| vec![normalize_ident(schema.ident_rules(), database_name)]);
    }
    let name = if namespace.is_root() {
        Some("main")
    } else {
        schema.namespace_name(namespace)
    };
    Some(name.into_iter().map(str::to_string).collect())
}

/// How the SELECT at `index`, with the result columns `columns` and the FROM
/// items `scope`, decides the ORDER BY term `term`, a term without
/// parentheses or COLLATE around it. None when the SELECT does not resolve
/// the term.
///
/// Only user-provided aliases (`AS x` or elided form) are aliases here.
/// `As::ImplicitColumnName` is synthesized by the parser from the original
/// expression text to label unaliased columns and is decoupled from the
/// underlying expression. SQLite rewrites ORDER BY refs to such a column along
/// with the column.
fn resolve_order_by_term_in(
    rules: &dyn IdentRules,
    index: usize,
    columns: &[ast::ResultColumn],
    scope: &[RenameFromItem],
    term: &ast::Expr,
) -> Option<OrderByTerm> {
    if let ast::Expr::Id(name) | ast::Expr::Name(name) = term {
        let name = normalize_ident(rules, name.as_str());
        if let Some((_, item)) = output_column_named(rules, columns, scope, &name) {
            return Some(match item {
                Some(item) if scope[item].renames_column => OrderByTerm::NewName,
                _ => OrderByTerm::Kept,
            });
        }
    }
    let term_source = order_by_column_source(rules, scope, term);
    let canonical_term = canonical_order_by_expr(rules, scope, term)?;
    columns
        .iter()
        .any(|column| match column {
            ast::ResultColumn::Expr(expr, _) => canonical_order_by_expr(rules, scope, expr)
                .is_some_and(|canonical| {
                    crate::util::exprs_are_equivalent_as_written(&canonical_term, &canonical)
                }),
            ast::ResultColumn::Star => term_source.is_some(),
            ast::ResultColumn::TableStar(qualifier) => {
                term_source.as_ref().is_some_and(|(item, _)| {
                    item.is_named(None, &normalize_ident(rules, qualifier.as_str()))
                })
            }
        })
        .then_some(OrderByTerm::Select(index))
}

/// The output column that the bare name `name`, normalized, names in a
/// SELECT with the result columns `columns` and the FROM items `items`, as
/// SQLite's resolveAsName finds it: the first result column with the alias
/// `name`, or the first column of a `*` with that name. The index of the
/// result column, and for a `*`, the index of the FROM item of the column.
/// None when no output column has the name.
fn output_column_named(
    rules: &dyn IdentRules,
    columns: &[ast::ResultColumn],
    items: &[RenameFromItem],
    name: &str,
) -> Option<(usize, Option<usize>)> {
    // A `*` has a column of each column of the FROM items that it reads.
    let star_column = |qualifier: Option<&ast::Name>| {
        let qualifier = qualifier.map(|qualifier| normalize_ident(rules, qualifier.as_str()));
        items.iter().position(|item| {
            qualifier
                .as_deref()
                .is_none_or(|qualifier| item.is_named(None, qualifier))
                && item.has_column(name)
        })
    };
    columns
        .iter()
        .enumerate()
        .find_map(|(index, column)| match column {
            ast::ResultColumn::Expr(_, Some(alias)) if alias.is_explicit() => {
                same(rules, alias.name().as_str(), name).then_some((index, None))
            }
            ast::ResultColumn::Expr(..) => None,
            ast::ResultColumn::Star => star_column(None).map(|item| (index, Some(item))),
            ast::ResultColumn::TableStar(qualifier) => {
                star_column(Some(qualifier)).map(|item| (index, Some(item)))
            }
        })
}

/// `expr` without the parentheses and COLLATE around it, and with each
/// column reference in one form for the FROM item of `scope`, also of a
/// group in parentheses, and the column that it names. So two expressions
/// that SQLite resolves to the same columns compare equal. None when a
/// column reference outside subqueries names no FROM item of `scope`, or
/// more than one.
fn canonical_order_by_expr(
    rules: &dyn IdentRules,
    scope: &[RenameFromItem],
    expr: &ast::Expr,
) -> Option<ast::Expr> {
    let mut canonical = skip_parens_and_collate(expr).clone();
    let mut resolved = true;
    walk_expr_mut(
        &mut canonical,
        &mut |e: &mut ast::Expr| -> Result<WalkControl> {
            if let Some((item, column)) = order_by_column_source(rules, scope, e) {
                // The position of the item names it, also in a group.
                let source = position_in_items(scope, item)
                    .expect("find_from_item finds an item of the scope or of its groups")
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(".");
                *e = ast::Expr::Qualified(ast::Name::exact(source), ast::Name::exact(column));
            } else if matches!(
                e,
                ast::Expr::Id(_)
                    | ast::Expr::Name(_)
                    | ast::Expr::Qualified(..)
                    | ast::Expr::DoublyQualified(..)
            ) {
                resolved = false;
            }
            Ok(WalkControl::Continue)
        },
    )
    .expect("the closure does not fail");
    resolved.then_some(canonical)
}

/// The FROM item of `scope`, or of a group in parentheses among its items
/// ([RenameFromItem::nested]), that the column reference `expr` names, as
/// [find_from_item] finds it, and the normalized name of the column. None
/// when `expr` is not a column reference, or when it names no such item.
fn order_by_column_source<'a>(
    rules: &dyn IdentRules,
    scope: &'a [RenameFromItem],
    expr: &ast::Expr,
) -> Option<(&'a RenameFromItem, String)> {
    let (database, qualifier, column) = match expr {
        ast::Expr::Id(column) | ast::Expr::Name(column) => (None, None, column),
        ast::Expr::Qualified(qualifier, column) => (None, Some(qualifier), column),
        ast::Expr::DoublyQualified(database, qualifier, column) => {
            (Some(database), Some(qualifier), column)
        }
        _ => return None,
    };
    let normalize = |name: &ast::Name| normalize_ident(rules, name.as_str());
    let database = database.map(normalize);
    let qualifier = qualifier.map(normalize);
    let column = normalize(column);
    let FoundFromItem::Item(item) = find_from_item(
        rules,
        std::iter::once(scope),
        database.as_deref(),
        qualifier.as_deref(),
        &column,
    ) else {
        return None;
    };
    Some((item, column))
}

/// The SELECTs of the compound `body`, in order.
pub(crate) fn one_selects(body: &ast::SelectBody) -> impl Iterator<Item = &ast::OneSelect> {
    std::iter::once(&body.select).chain(body.compounds.iter().map(|compound| &compound.select))
}

/// The SELECTs of the compound `body`, in order, to change them.
pub(crate) fn one_selects_mut(
    body: &mut ast::SelectBody,
) -> impl Iterator<Item = &mut ast::OneSelect> {
    std::iter::once(&mut body.select).chain(
        body.compounds
            .iter_mut()
            .map(|compound| &mut compound.select),
    )
}

/// Gives the name in `term`, an ORDER BY term that [OrderByTerm::NewName]
/// decides, the name `new_name`, and returns the name as written before. The
/// parentheses and COLLATE around the name stay.
pub(crate) fn rename_order_by_name(term: &mut ast::Expr, new_name: ast::Name) -> ast::Name {
    match term {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            rename_order_by_name(&mut exprs[0], new_name)
        }
        ast::Expr::Collate(inner, _) => rename_order_by_name(inner, new_name),
        ast::Expr::Id(name) | ast::Expr::Name(name) => std::mem::replace(name, new_name),
        _ => crate::turso_assert_unreachable!("OrderByTerm::NewName decides only a name"),
    }
}

/// Renames the table `old_tbl` of a namespace to `new_tbl` in `select`, the
/// body of a view. A name written without a qualifier is the table only when
/// `unqualified_names_table`, that is, when the view is in the table's
/// namespace; a qualified name is the table only when its qualifier is one
/// of `table_qualifiers`, the names of the table's database or namespace,
/// or for any qualifier when `table_qualifiers` is None. `tables` are the
/// tables and views with the old name that the view can read, see
/// [TableRenameScope::table_of_name].
fn rewrite_select_namespace_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    old_tbl: &str,
    new_tbl: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
    tables: Option<&TablesWithOldName>,
) {
    rewrite_select_in_scope(
        select,
        TableRenameScope {
            unqualified_names_table,
            table_qualifiers,
            tables,
            ..TableRenameScope::new(rules, old_tbl, new_tbl)
        },
    );
}

/// Writes the qualifier `qualifier` in front of each reference to table
/// `tbl` in `select` that has no qualifier. A reference to a CTE named `tbl`
/// is left as written.
pub(crate) fn qualify_select_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    tbl: &str,
    qualifier: &str,
) {
    rewrite_select_in_scope(
        select,
        TableRenameScope {
            table_qualifiers: Some(&[]),
            new_qualifier: Some(qualifier),
            ..TableRenameScope::new(rules, tbl, tbl)
        },
    );
}

#[derive(Clone, Copy)]
struct TableRenameScope<'a> {
    rules: &'a dyn IdentRules,
    old_tbl: &'a str,
    new_tbl: &'a str,
    table_is_visible: bool,
    qualifier_is_table: bool,
    /// Whether a name written without a qualifier can be the table.
    unqualified_names_table: bool,
    /// Whether the table that a trigger command changes, which has no
    /// qualifier, can be the table. SQLite renames it by its name in a TEMP
    /// trigger, also when the search of a name without a qualifier finds a
    /// table of another database first.
    unqualified_targets_table: bool,
    /// The qualifiers that name the table's namespace; None takes any.
    table_qualifiers: Option<&'a [String]>,
    /// When set, a reference to the table keeps its name and gets this
    /// qualifier, and column qualifiers and table functions are left alone.
    new_qualifier: Option<&'a str>,
    /// Whether a column qualifier with the old name names the table that a
    /// trigger command changes, while that table gets the new name and the
    /// qualifier keeps the old name, see [Self::inside_command_target].
    qualifier_is_kept_target: bool,
    /// Gets the first column name that keeps the old name while it names the
    /// table of a trigger command, see [rewrite_trigger_table_refs].
    kept_name: Option<&'a RefCell<Option<String>>>,
    /// The columns of the renamed table, when its name is also the name of a
    /// row of the trigger, see [Self::column_names_table].
    table_columns: Option<&'a HashSet<String>>,
    /// The names that the row of the trigger with the old name has, when the
    /// trigger has such a row: its columns, and the names of its rowid, see
    /// [Self::column_names_table].
    trigger_row_columns: Option<&'a [String]>,
    /// Whether the SELECT or the command of a name has the FROM item or the
    /// table of the command that a qualifier with the old name names, see
    /// [Self::column_names_table].
    qualifier_item_is_local: bool,
    /// The tables and views with the old name, when the caller knows them,
    /// see [Self::table_of_name].
    tables: Option<&'a TablesWithOldName>,
    /// The FROM items in scope, see [Self::table_of_name].
    frame: Option<&'a ItemFrame<'a>>,
    /// The CTEs of the WITH clauses around the scope, as the view code finds
    /// their columns, see [Self::item_of].
    ctes: Option<&'a HashMap<String, ViewColumnSchema>>,
    /// Whether the rename knows the columns of the CTEs in scope, so that it
    /// can find the columns of the FROM items, see [Self::known_schemas].
    /// False inside a WITH clause whose columns the view code cannot find.
    ctes_known: bool,
    /// Whether a qualifier `excluded` that names no FROM item names the row
    /// that the INSERT did not insert: in the DO UPDATE clause of an upsert,
    /// see [Self::inside_do_update].
    excluded_names_row: bool,
    /// Whether such a qualifier `excluded` names the row of a command table
    /// that gets the new name by its name ([ReadsRenamedTable::ByNameOnly]),
    /// see [Self::note_excluded_column_of_kept_table].
    excluded_reads_kept_target: bool,
    /// Whether the scope is an expression of a trigger command outside its
    /// subqueries, where [Self::note_column_of_kept_table] checks the column
    /// names without a table name.
    in_command_expression: bool,
}

/// The FROM items of one SELECT, or the table of a trigger command with the
/// FROM items of an UPDATE, as one scope of [find_from_item], for the rename
/// of a table, see [TableRenameScope::table_of_name].
struct ItemFrame<'a> {
    items: Vec<RenameFromItem>,
    /// The frame of the SELECT or command around this one.
    outer: Option<&'a ItemFrame<'a>>,
}

impl ItemFrame<'_> {
    /// Whether an item of this frame or of a frame around it, also an item of
    /// a group in parentheses, has the normalized qualifier `qualifier`.
    fn has_item_named(&self, qualifier: &str) -> bool {
        self.items
            .iter()
            .flat_map(item_and_nested)
            .any(|item| item.qualifier.as_deref() == Some(qualifier))
            || self
                .outer
                .is_some_and(|outer| outer.has_item_named(qualifier))
    }

    /// What the column name `qualifier.column`, both normalized, names among
    /// the items of the frame, as [find_from_item] finds it. A view or a
    /// trigger resolved each of its names before the rename, as SQLite
    /// checks. So when one item whose columns the rename knows has the column,
    /// an item whose columns the rename does not know, as a CTE when the
    /// caller gives no schemas ([TablesWithOldName::schemas]), does not have
    /// it, and the name names the one item, as `t.a` in
    /// `WITH t AS (SELECT 4 AS c) SELECT t.a FROM main.t JOIN t`. A name with
    /// the database name `database` names only an item of that database.
    fn find(
        &self,
        rules: &dyn IdentRules,
        database: Option<&str>,
        qualifier: &str,
        column: &str,
    ) -> FoundFromItem<'_> {
        let found = find_from_item(
            rules,
            std::iter::once(self.items.as_slice()),
            database,
            Some(qualifier),
            column,
        );
        if !matches!(found, FoundFromItem::Ambiguous) {
            return found;
        }
        let mut known = self
            .items
            .iter()
            .filter(|item| item.is_named(database, qualifier) && item.has_column(column));
        match (known.next(), known.next()) {
            (Some(item), None) => FoundFromItem::Item(item),
            _ => FoundFromItem::Ambiguous,
        }
    }
}

impl<'a> TableRenameScope<'a> {
    fn new(rules: &'a dyn IdentRules, old_tbl: &'a str, new_tbl: &'a str) -> Self {
        Self {
            rules,
            old_tbl,
            new_tbl,
            table_is_visible: true,
            qualifier_is_table: true,
            unqualified_names_table: true,
            unqualified_targets_table: true,
            table_qualifiers: None,
            new_qualifier: None,
            qualifier_is_kept_target: false,
            kept_name: None,
            table_columns: None,
            trigger_row_columns: None,
            qualifier_item_is_local: false,
            tables: None,
            frame: None,
            ctes: None,
            ctes_known: true,
            excluded_names_row: false,
            excluded_reads_kept_target: false,
            in_command_expression: false,
        }
    }

    fn inside_with_clause(self, with: &ast::With) -> Self {
        if with.ctes.iter().any(|cte| self.is_old_name(&cte.tbl_name)) {
            Self {
                table_is_visible: false,
                qualifier_is_table: false,
                ..self
            }
        } else {
            self
        }
    }

    fn inside_one_select(self, one: &ast::OneSelect) -> Self {
        // An item of a SELECT around this one is not local here.
        let scope = Self {
            qualifier_item_is_local: false,
            ..self
        };
        match one {
            ast::OneSelect::Select {
                from: Some(from), ..
            } => scope.inside_from_clause(from),
            _ => scope,
        }
    }

    fn inside_from_clause(self, from: &ast::FromClause) -> Self {
        match self.qualifier_target_in_from_clause(from) {
            Some(qualifier_is_table) => Self {
                qualifier_is_table,
                qualifier_is_kept_target: false,
                qualifier_item_is_local: true,
                ..self
            },
            None => self,
        }
    }

    /// The scope inside a trigger command that changes `target`. A column
    /// qualifier with the old name names `target`, which has no qualifier,
    /// so it is the table only when a name without a qualifier is. As in
    /// SQLite, [Self::rename_command_target] gives `target` the new name by
    /// its name, so such a qualifier can keep the old name while `target`
    /// gets the new name.
    fn inside_command_target(self, target: &ast::Name) -> Self {
        if self.is_old_name(target) {
            Self {
                qualifier_is_table: self.unqualified_names_table,
                qualifier_is_kept_target: self.unqualified_targets_table
                    && !self.unqualified_names_table,
                qualifier_item_is_local: true,
                ..self
            }
        } else {
            self
        }
    }

    /// Renames `target`, the table that a trigger command changes, when it
    /// is the table. It has no qualifier.
    fn rename_command_target(&self, target: &mut ast::Name) {
        if self.unqualified_targets_table && self.is_old_name(target) {
            *target = self.new_name();
        }
    }

    /// The scope in the SET and WHERE clauses of an UPDATE of a trigger with
    /// the FROM clause `from`. [Self::rename_update_from_items] gives a FROM
    /// item of the UPDATE with the old name the new name by its name. So when
    /// the first item that a column qualifier with the old name names is such
    /// an item, the qualifier is the table only when the name of the item is,
    /// and it can keep the old name while the item gets the new name, as for
    /// the table of the command, see [Self::inside_command_target].
    fn inside_update_from_clause(self, from: &ast::FromClause) -> Self {
        let scope = self.inside_from_clause(from);
        match self.update_item_renamed_by_name(from) {
            Some(names_table) => Self {
                qualifier_is_table: names_table,
                qualifier_is_kept_target: !names_table,
                qualifier_item_is_local: true,
                ..scope
            },
            None => scope,
        }
    }

    /// Whether the first FROM item of `from`, the FROM clause of an UPDATE,
    /// that a column qualifier with the old name names, as
    /// [Self::qualifier_target_in_from_clause] finds it, is the table, when
    /// [Self::rename_update_from_items] gives that item the new name by its
    /// name: a table with the old name and without an alias or a database
    /// name. None when the first such item is another item, when a later item
    /// has the old name as its alias, or when no item has the old name.
    fn update_item_renamed_by_name(&self, from: &ast::FromClause) -> Option<bool> {
        let items = from_scope_items(from, from.joins.len());
        let position = items
            .iter()
            .position(|(table, _)| self.qualifier_target(table).is_some())?;
        // A later item with the old name as its alias keeps that name after
        // the rename, as `main.t AS t` in `FROM t JOIN main.t AS t`, so a
        // qualifier with the old name can name that item. As on main, the
        // qualifier then keeps its name.
        if items[position + 1..]
            .iter()
            .any(|(table, _)| self.qualifier_target(table) == Some(false))
        {
            return None;
        }
        match items[position].0.as_ref() {
            ast::SelectTable::Table(name, None, _)
                if self.unqualified_targets_table && name.namespace.is_none() =>
            {
                Some(self.renames_table(name))
            }
            _ => None,
        }
    }

    /// Renames the FROM items of `from`, the FROM clause of an UPDATE of a
    /// trigger, that SQLite gives the new name by their name
    /// (sqlite_rename_table), as the table that the command changes: each
    /// table with the old name that is an item of the list itself, and not a
    /// table of a subquery or of a group of more items in parentheses. A
    /// TEMP trigger finds such an item without a database name in another
    /// database when that database has a table with the old name first. An
    /// item with the database name of another database then names a table
    /// that does not exist, so SQLite refuses the rename. The walk notes
    /// such an item.
    fn rename_update_from_items(&self, from: &mut ast::FromClause) {
        self.rename_update_from_item(&mut from.select, true);
        for join in &mut from.joins {
            self.rename_update_from_item(&mut join.table, false);
        }
    }

    /// [Self::rename_update_from_items] for `table`, an item of a FROM list,
    /// as SQLite's parser builds the list ([from_group]). `starts_list` is
    /// true for the first item of the list.
    fn rename_update_from_item(&self, table: &mut ast::SelectTable, starts_list: bool) {
        match from_group(table, starts_list) {
            Some(FromGroup::PartOfList) => {
                let ast::SelectTable::Sub(group, _) = table else {
                    unreachable!("only a group in parentheses is a part of the list");
                };
                self.rename_update_from_items(group);
            }
            Some(FromGroup::OneItem) => {
                let ast::SelectTable::Sub(group, _) = table else {
                    unreachable!("only a group in parentheses has one item");
                };
                self.rename_update_from_item(&mut group.select, false);
            }
            Some(FromGroup::Nested) => {}
            None => {
                let ast::SelectTable::Table(name, _, _) = table else {
                    return;
                };
                // The walk renames the table by its search.
                if !self.unqualified_targets_table
                    || !self.is_old_name(&name.name)
                    || self.renames_table(name)
                {
                    return;
                }
                match &name.namespace {
                    None => name.name = self.new_name(),
                    Some(database) => self.note_broken_name(format!(
                        "no such table: {}.{}",
                        database.as_str(),
                        self.new_tbl
                    )),
                }
            }
        }
    }

    /// The scope in the DO UPDATE clause of an upsert. As in SQLite's
    /// lookupName, a qualifier `excluded` there that names no FROM item names
    /// the row that the INSERT did not insert. So a qualifier `excluded` that
    /// keeps the old name while the table of the command gets the new name
    /// names that row after the rename, and does not break.
    fn inside_do_update(self) -> Self {
        // The frame of the command has its table first, see
        // [Self::command_frame].
        let excluded_reads_kept_target = self
            .frame
            .and_then(|frame| frame.items.first())
            .is_some_and(|target| target.renamed_table == ReadsRenamedTable::ByNameOnly);
        let scope = Self {
            excluded_names_row: true,
            excluded_reads_kept_target,
            ..self
        };
        if same(self.rules, self.old_tbl, "excluded") {
            Self {
                qualifier_is_kept_target: false,
                ..scope
            }
        } else {
            scope
        }
    }

    /// What a column qualifier with the old name names among the items of
    /// `from`, as SQLite's lookupName finds it: Some(true) for the table,
    /// Some(false) for an item with the old name as its alias, and None when
    /// no item has the old name. The items are those that the planner puts in
    /// scope ([from_scope_items]). So in `FROM z, (t AS t)`, the group of one
    /// item is the table `t` without an alias, as SQLite's parser builds it,
    /// and the qualifier `t` names the table.
    fn qualifier_target_in_from_clause(&self, from: &ast::FromClause) -> Option<bool> {
        from_scope_items(from, from.joins.len())
            .iter()
            .find_map(|(table, _)| self.qualifier_target(table))
    }

    fn qualifier_target(&self, table: &ast::SelectTable) -> Option<bool> {
        match table {
            ast::SelectTable::Table(_, Some(alias), _)
            | ast::SelectTable::TableCall(_, _, Some(alias), _)
            | ast::SelectTable::Select {
                alias: Some(alias), ..
            }
            | ast::SelectTable::Sub(_, Some(alias)) => {
                self.is_old_name(alias.name()).then_some(false)
            }
            ast::SelectTable::Table(name, None, _)
            | ast::SelectTable::TableCall(name, _, None, _) => self
                .is_old_name(&name.name)
                .then(|| self.renames_table(name)),
            ast::SelectTable::Select { alias: None, .. } => None,
            ast::SelectTable::Sub(from, None) => self.qualifier_target_in_from_clause(from),
        }
    }

    fn renames_table(&self, name: &ast::QualifiedName) -> bool {
        let names_table = match &name.namespace {
            Some(qualifier) => self.qualifier_names_table_namespace(qualifier),
            None => self.table_is_visible && self.unqualified_names_table,
        };
        names_table && self.is_old_name(&name.name)
    }

    fn qualifier_names_table_namespace(&self, qualifier: &ast::Name) -> bool {
        self.table_qualifiers.is_none_or(|qualifiers| {
            let qualifier = normalize_ident(self.rules, qualifier.as_str());
            qualifiers.contains(&qualifier)
        })
    }

    fn renames_qualifier(&self, name: &ast::Name) -> bool {
        self.new_qualifier.is_none() && self.qualifier_is_table && self.is_old_name(name)
    }

    /// Renames `tbl` in the column reference `[schema.]tbl.col` when it names
    /// the renamed table, as SQLite does, when [Self::table_of_name] does not
    /// decide. With a list of qualifiers, the schema name of `schema.tbl.col`
    /// decides which table it names. A scope without a list of qualifiers
    /// takes any schema name: SQLite binds a CHECK or an index WHERE to its
    /// own table whatever the schema name is.
    fn rename_column_table(
        &self,
        schema: Option<&ast::Name>,
        tbl: &mut ast::Name,
        column: &ast::Name,
    ) {
        let names_table = match (schema, self.table_qualifiers) {
            (Some(schema), Some(_)) => {
                self.new_qualifier.is_none()
                    && self.is_old_name(tbl)
                    && self.qualifier_names_table_namespace(schema)
            }
            // A name with a database name never names a row of the trigger.
            (Some(_), None) => self.renames_qualifier(tbl),
            (None, _) => self.renames_qualifier(tbl) && self.column_names_table(column),
        };
        if names_table {
            *tbl = self.new_name();
        }
    }

    /// Whether `column`, with a qualifier that names the FROM item or the
    /// table of the command with the old name, names the renamed table, when
    /// [Self::table_of_name] does not decide. When the old name is also the
    /// name of a row of the trigger, as SQLite's lookupName finds it, the item
    /// has only its own columns. In each
    /// SELECT, the row of the trigger comes after the items of that SELECT,
    /// and before the items of the SELECTs around it. So `new.a` in `UPDATE
    /// new SET x = new.a` names the row when the table `new` has no column
    /// `a`, and `new.x` in `(SELECT new.x) FROM new` names the row when the
    /// row has a column `x`. A name of the rowid that is no column of the
    /// table names the row when the row has a rowid, also when the item is in
    /// the SELECT of the name, and else the rowid of the table, as `new.rowid`
    /// in a DELETE trigger, which has no row `new`.
    fn column_names_table(&self, column: &ast::Name) -> bool {
        let Some(table_columns) = self.table_columns else {
            return true;
        };
        let row_has_column = self.trigger_row_has_column(column);
        let column = normalize_ident(self.rules, column.as_str());
        if table_columns.contains(&column) {
            return self.qualifier_item_is_local || !row_has_column;
        }
        crate::translate::planner::ROWID_STRS.contains(&column.as_str()) && !row_has_column
    }

    /// Renames `tbl` in the column name `[database.]tbl.column`, when
    /// [Self::table_of_name] decides what the name names, and returns whether
    /// it decides.
    fn rename_by_frames(
        &self,
        database: Option<&ast::Name>,
        tbl: &mut ast::Name,
        column: &ast::Name,
    ) -> bool {
        if self.new_qualifier.is_some() || !self.is_old_name(tbl) {
            return false;
        }
        match self.table_of_name(database, tbl, column) {
            Some(renames) => {
                if renames {
                    *tbl = self.new_name();
                }
                true
            }
            None => false,
        }
    }

    /// What the column name `[database.]tbl.column`, with the old name as
    /// `tbl`, names among the FROM items in scope, as SQLite's lookupName
    /// finds it with [find_from_item]: in the frame of the SELECT
    /// or the command of the name, then in each frame around it
    /// ([ItemFrame::find]). So a FROM item of a subquery hides an item of a
    /// SELECT around it only for the columns that it has, and between two
    /// items with the old name, the rule of a USING clause or a NATURAL join
    /// decides, as `t.a` in `FROM temp.t LEFT JOIN main.t USING (a)` names
    /// `temp.t`. A name that names the renamed table gets the new name also
    /// when another item of its frame has the old name as its alias, as `t.b`
    /// in `SELECT t.b FROM t JOIN z AS t` when `z` has no column `b`, so that
    /// the view or the trigger still reads the table. SQLite keeps the
    /// qualifier there (lookupName), which then names the other item, and
    /// refuses the rename. Some(true) when the name names the renamed table
    /// and its qualifier gets the new name, Some(false) when the qualifier
    /// keeps the old name, and None when the caller does not know the tables
    /// with the old name ([TablesWithOldName]) or no item in scope has the
    /// column. The flags of the scope decide then, see
    /// [Self::rename_column_table]. A name with a database name names only an
    /// item of that database ([RenameFromItem::databases]), and never the row
    /// of the trigger.
    fn table_of_name(
        &self,
        database: Option<&ast::Name>,
        tbl: &ast::Name,
        column: &ast::Name,
    ) -> Option<bool> {
        self.tables?;
        let database = database.map(|database| normalize_ident(self.rules, database.as_str()));
        let database = database.as_deref();
        let qualifier = normalize_ident(self.rules, tbl.as_str());
        let column_name = normalize_ident(self.rules, column.as_str());
        let names_row = database.is_none() && self.trigger_row_has_column(column);
        let mut frame = self.frame;
        while let Some(current) = frame {
            match current.find(self.rules, database, &qualifier, &column_name) {
                FoundFromItem::Item(item) => {
                    return Some(self.renames_name_of(item, database, tbl, column))
                }
                FoundFromItem::Ambiguous => return Some(false),
                FoundFromItem::NotFound => {}
            }
            // As in SQLite's lookupName, the row of the trigger comes after
            // the items of each SELECT, and then the row id of the one item
            // with the name that has a row id.
            if names_row {
                return Some(false);
            }
            if crate::translate::planner::ROWID_STRS.contains(&column_name.as_str()) {
                // A group in parentheses has the row ids of its items
                // ([RenameFromItem::nested]).
                let mut row_ids = current
                    .items
                    .iter()
                    .flat_map(item_and_nested)
                    .filter(|item| item.row_id && item.is_named(database, &qualifier));
                match (row_ids.next(), row_ids.next()) {
                    (Some(item), None) => {
                        return Some(self.renames_name_of(item, database, tbl, column))
                    }
                    (Some(_), Some(_)) => return Some(false),
                    (None, _) => {}
                }
            }
            frame = current.outer;
        }
        names_row.then_some(false)
    }

    /// Whether the column name `tbl.column` names the renamed table when it
    /// names `item`, see [Self::table_of_name]. Notes the name when it keeps
    /// the old name while the item gets the new name by its name
    /// ([ReadsRenamedTable::ByNameOnly]): the name then names no table.
    fn renames_name_of(
        &self,
        item: &RenameFromItem,
        database: Option<&str>,
        tbl: &ast::Name,
        column: &ast::Name,
    ) -> bool {
        match item.renamed_table {
            ReadsRenamedTable::Yes => true,
            ReadsRenamedTable::No => false,
            ReadsRenamedTable::ByNameOnly => {
                // As SQLite's lookupName finds it, a qualifier `new` or `old`
                // that names no FROM item names the row of the trigger, and a
                // qualifier `excluded` in the DO UPDATE of an upsert names the
                // row that the INSERT did not insert. So such a qualifier does
                // not break when the item gets the new name, if the row has the
                // column.
                let names_row = database.is_none()
                    && ((self.old_name_is_trigger_row() && self.trigger_row_has_column(column))
                        || (self.excluded_names_row && same(self.rules, self.old_tbl, "excluded")));
                if !names_row {
                    let database = database
                        .map(|database| format!("{database}."))
                        .unwrap_or_default();
                    self.note_broken_name(format!(
                        "no such column: {database}{}.{}",
                        tbl.as_str(),
                        column.as_str()
                    ));
                }
                false
            }
        }
    }

    /// This scope with the FROM items of `frame` in scope, see
    /// [Self::table_of_name].
    fn with_frame<'b>(self, frame: &'b ItemFrame<'b>) -> TableRenameScope<'b>
    where
        'a: 'b,
    {
        TableRenameScope {
            frame: Some(frame),
            ..self
        }
    }

    /// The scope inside a WITH clause, with `ctes`, the CTEs of the clause and
    /// of the WITH clauses around this scope, when the view code finds their
    /// columns ([Self::cte_columns]). With None, the scope does not know the
    /// columns of the FROM items ([Self::known_schemas]).
    fn inside_ctes<'b>(
        self,
        ctes: Option<&'b HashMap<String, ViewColumnSchema>>,
    ) -> TableRenameScope<'b>
    where
        'a: 'b,
    {
        TableRenameScope {
            ctes_known: ctes.is_some(),
            ctes: ctes.or(self.ctes),
            ..self
        }
    }

    /// Whether `select`, or a SELECT inside it, has a CTE or a FROM item with
    /// the old name as its name or its alias, when the rename knows the
    /// schemas ([Self::known_schemas]).
    fn has_old_name_items(&self, select: &ast::Select) -> bool {
        if self.known_schemas().is_none() {
            return false;
        }
        let mut items = OldNameItems {
            rules: self.rules,
            old_tbl: self.old_tbl,
            found: false,
        };
        let _ = crate::util::visit_select(select, &mut items);
        items.found
    }

    /// The CTEs of the WITH clause of `select` and of the WITH clauses
    /// around this scope, with the columns that the view code finds for them,
    /// before the rename changes them. None when the caller gives no schemas,
    /// or when the view code cannot find them.
    fn cte_columns(&self, select: &ast::Select) -> Option<HashMap<String, ViewColumnSchema>> {
        let schemas = self.known_schemas()?;
        let outer = self.ctes.cloned().unwrap_or_default();
        extract_cte_columns(NamespaceId::ROOT, select, schemas.source(), &outer).ok()
    }

    /// The frame of the FROM items of `one` inside the frames of this scope,
    /// see [Self::table_of_name]. A SELECT without a FROM clause has a frame
    /// without items, because SQLite looks up the row of a trigger after the
    /// items of each SELECT.
    fn select_frame(&self, one: &ast::OneSelect) -> ItemFrame<'a> {
        match one {
            ast::OneSelect::Select {
                from: Some(from), ..
            } => self.frame_of_from(from),
            _ => ItemFrame {
                items: Vec::new(),
                outer: self.frame,
            },
        }
    }

    /// The frame of the FROM items of `from` inside the frames of this scope.
    fn frame_of_from(&self, from: &ast::FromClause) -> ItemFrame<'a> {
        let mut items = Vec::new();
        self.push_from_items(from, &mut items);
        ItemFrame {
            items,
            outer: self.frame,
        }
    }

    /// The frame of a trigger command that changes `target`, with the FROM
    /// clause `from` of an UPDATE, inside the frames of this scope. As SQLite's
    /// sqlite3TriggerStepSrc puts them in scope, the table of the command is
    /// the first item, and the FROM items of an UPDATE come after it.
    /// [Self::rename_update_from_items] gives a FROM item of an UPDATE with
    /// the old name the new name by its name, as the table of the command.
    fn command_frame(&self, target: &ast::Name, from: Option<&ast::FromClause>) -> ItemFrame<'a> {
        let mut items = vec![self.command_item(target)];
        let Some(from) = from else {
            return ItemFrame {
                items,
                outer: self.frame,
            };
        };
        for (table, join) in from_scope_items(from, from.joins.len()) {
            let mut item = self.item_of(&table);
            if let ast::SelectTable::Table(name, None, _) = table.as_ref() {
                if name.namespace.is_none()
                    && item.renamed_table == ReadsRenamedTable::No
                    && self.unqualified_targets_table
                    && self.is_old_name(&name.name)
                {
                    item.renamed_table = ReadsRenamedTable::ByNameOnly;
                }
            }
            if let Some(join) = join {
                item.set_join(self.rules, join, &items);
            }
            items.push(item);
        }
        ItemFrame {
            items,
            outer: self.frame,
        }
    }

    /// `target`, the table of a trigger command, as a FROM item, see
    /// [Self::command_frame]. Its name finds the renamed table when a name
    /// without a qualifier does ([Self::inside_command_target]), and
    /// [Self::rename_command_target] gives it the new name by its name in
    /// other cases too.
    fn command_item(&self, target: &ast::Name) -> RenameFromItem {
        if !self.is_old_name(target) {
            let name = ast::QualifiedName::single(target.clone());
            let table = ast::SelectTable::Table(name.clone(), None, None);
            return self.table_item(&table, &name, &None);
        }
        let renamed_table = if self.unqualified_names_table {
            ReadsRenamedTable::Yes
        } else if self.unqualified_targets_table {
            ReadsRenamedTable::ByNameOnly
        } else {
            ReadsRenamedTable::No
        };
        self.old_name_item(renamed_table == ReadsRenamedTable::Yes, None, renamed_table)
    }

    /// Adds to `items` the FROM items that `from` puts in scope
    /// ([from_scope_items]), as [find_from_item] reads them, with their joins.
    fn push_from_items(&self, from: &ast::FromClause, items: &mut Vec<RenameFromItem>) {
        for (table, join) in from_scope_items(from, from.joins.len()) {
            let mut item = self.item_of(&table);
            if let Some(join) = join {
                item.set_join(self.rules, join, items);
            }
            items.push(item);
        }
    }

    /// `table`, a FROM item, as [find_from_item] reads it, with its columns,
    /// its database and its row id, as SQLite's lookupName reads them. A table
    /// or view with the old name and without an alias has the columns of the
    /// table or view with the old name that the name finds
    /// ([TablesWithOldName]). Another item with the old name as its alias or
    /// its name has the columns that the view code finds, when the caller
    /// gives the schemas ([Self::known_schemas]). Only a column name with the
    /// old name as its qualifier gets the new name, and such a name names
    /// only an item with that name, so the other items need no columns.
    fn item_of(&self, table: &ast::SelectTable) -> RenameFromItem {
        let rules = self.rules;
        match table {
            ast::SelectTable::Table(name, alias, _)
            | ast::SelectTable::TableCall(name, _, alias, _) => {
                if alias.is_none() && self.is_old_name(&name.name) {
                    // A CTE with the old name hides the table, see
                    // [Self::inside_with_clause].
                    if name.namespace.is_none() && !self.table_is_visible {
                        return self.table_item(table, name, alias);
                    }
                    let renamed = self.renames_table(name);
                    let database = name
                        .namespace
                        .as_ref()
                        .map(|database| normalize_ident(rules, database.as_str()));
                    let renamed_table = if renamed {
                        ReadsRenamedTable::Yes
                    } else {
                        ReadsRenamedTable::No
                    };
                    return self.old_name_item(renamed, database.as_deref(), renamed_table);
                }
                self.table_item(table, name, alias)
            }
            ast::SelectTable::Select { alias, .. } => {
                let qualifier = item_qualifier(rules, alias, None);
                RenameFromItem {
                    columns: self.columns_of_named_item(table, &qualifier),
                    ..Self::item_without_columns(qualifier)
                }
            }
            ast::SelectTable::Sub(group, alias) => {
                let mut nested = Vec::new();
                self.push_from_items(group, &mut nested);
                let qualifier = item_qualifier(rules, alias, None);
                RenameFromItem {
                    nested,
                    columns: self.columns_of_named_item(table, &qualifier),
                    ..Self::item_without_columns(qualifier)
                }
            }
        }
    }

    /// `table`, a FROM item that names the table, view, CTE or table-valued
    /// function `name` with the alias `alias`, and that [Self::old_name_item]
    /// does not give, as [Self::item_of] gives it.
    fn table_item(
        &self,
        table: &ast::SelectTable,
        name: &ast::QualifiedName,
        alias: &Option<ast::As>,
    ) -> RenameFromItem {
        let table_name = normalize_ident(self.rules, name.name.as_str());
        let qualifier = item_qualifier(self.rules, alias, Some(&table_name));
        let location = match table {
            ast::SelectTable::Table(..) if self.has_old_name(&qualifier) => {
                self.schema_location(name)
            }
            _ => None,
        };
        let (databases, row_id) = location.unwrap_or_default();
        RenameFromItem {
            databases,
            columns: self.columns_of_named_item(table, &qualifier),
            row_id,
            ..Self::item_without_columns(qualifier)
        }
    }

    /// The columns of `table`, a FROM item with the qualifier `qualifier`, see
    /// [Self::columns_of_item], when the qualifier is the old name, see
    /// [Self::item_of].
    fn columns_of_named_item(
        &self,
        table: &ast::SelectTable,
        qualifier: &Option<String>,
    ) -> Option<HashSet<String>> {
        self.has_old_name(qualifier)
            .then(|| self.columns_of_item(table))
            .flatten()
    }

    /// Whether `qualifier`, the normalized qualifier of a FROM item, is the
    /// old name.
    fn has_old_name(&self, qualifier: &Option<String>) -> bool {
        qualifier
            .as_deref()
            .is_some_and(|qualifier| same(self.rules, qualifier, self.old_tbl))
    }

    /// The normalized names of the columns of `table`, a FROM item, as the
    /// view code finds them. None when the rename does not know the schemas
    /// ([Self::known_schemas]), or when the view code cannot find them.
    fn columns_of_item(&self, table: &ast::SelectTable) -> Option<HashSet<String>> {
        let schemas = self.known_schemas()?;
        let empty = HashMap::default();
        let names = select_table_column_names(
            NamespaceId::ROOT,
            table,
            schemas.source(),
            self.ctes.unwrap_or(&empty),
        )
        .ok()?;
        Some(
            subquery_column_names(&names)
                .iter()
                .map(|name| normalize_ident(self.rules, name))
                .collect(),
        )
    }

    /// The names of the database of `name`, a table or view of the schemas
    /// that a FROM item names, and whether it has a row id, as SQLite's
    /// lookupName matches a database name and a name of the row id. None
    /// when the rename does not know the schemas, or when `name` names a CTE.
    fn schema_location(&self, name: &ast::QualifiedName) -> Option<(Vec<String>, bool)> {
        let schemas = self.known_schemas()?;
        let rules = self.rules;
        let table_name = normalize_ident(rules, name.name.as_str());
        let written = name
            .namespace
            .as_ref()
            .map(|database| normalize_ident(rules, database.as_str()));
        if written.is_none() && self.ctes.is_some_and(|ctes| ctes.contains_key(&table_name)) {
            return None;
        }
        let location = schemas
            .source()
            .locate(NamespaceId::ROOT, written.as_deref(), &table_name);
        let database = match (location.other_database, written) {
            (Some(database), _) => database.to_string(),
            (None, Some(written)) => written,
            (None, None) => schemas.database.clone(),
        };
        let row_id = location
            .schemas
            .schema()
            .get_table(location.namespace, &table_name)
            .is_some_and(|table| table.has_rowid());
        Some((vec![database], row_id))
    }

    /// The schemas where the SELECTs of the view or the trigger find their
    /// tables and views, when the caller gives them and the rename knows the
    /// columns of the CTEs in scope.
    fn known_schemas(&self) -> Option<&'a RenameSchemas> {
        self.tables?.schemas.as_ref().filter(|_| self.ctes_known)
    }

    /// A table or view with the old name and without an alias as a FROM item,
    /// with the columns of the renamed table when `renamed`, else of the table
    /// or view that the old name with the database name `database`, or
    /// without one, finds ([TablesWithOldName::found_by]).
    fn old_name_item(
        &self,
        renamed: bool,
        database: Option<&str>,
        renamed_table: ReadsRenamedTable,
    ) -> RenameFromItem {
        let table = self.tables.and_then(|tables| {
            if renamed {
                tables.renamed()
            } else {
                tables
                    .found_by(self.rules, database)
                    .filter(|table| !table.renamed)
            }
        });
        RenameFromItem {
            databases: table
                .map(|table| vec![table.database.clone()])
                .unwrap_or_default(),
            columns: table.and_then(|table| table.columns.clone()),
            row_id: table.is_some_and(|table| table.row_id),
            renamed_table,
            ..Self::item_without_columns(Some(normalize_ident(self.rules, self.old_tbl)))
        }
    }

    /// A FROM item with the qualifier `qualifier` whose columns the rename does
    /// not know, see [Self::item_of].
    fn item_without_columns(qualifier: Option<String>) -> RenameFromItem {
        RenameFromItem {
            qualifier,
            databases: Vec::new(),
            columns: None,
            row_id: false,
            renames_column: false,
            gains_new_name: false,
            renames_through_query: false,
            string_with_new_name: false,
            natural: false,
            join_info: None,
            nested: Vec::new(),
            renamed_table: ReadsRenamedTable::No,
            star: false,
        }
    }

    /// Notes the column name `[schema.]tbl.column` when it keeps the old name
    /// while it names the table of a trigger command that gets the new name.
    /// The name then names no table of the command after the rename.
    fn note_kept_name(&self, schema: Option<&ast::Name>, tbl: &ast::Name, column: &ast::Name) {
        // As in SQLite's lookupName, a qualifier `new` or `old` of a trigger
        // that names no FROM item names the row of the trigger. So it does
        // not break when the table of the command gets the new name, if the
        // trigger has that row and the row has the column. A name with a
        // database name, as `temp.new.x`, never names the row.
        let names_trigger_row = schema.is_none()
            && self.old_name_is_trigger_row()
            && self.trigger_row_has_column(column);
        if self.kept_name.is_none()
            || !self.qualifier_is_kept_target
            || !self.is_old_name(tbl)
            || names_trigger_row
        {
            return;
        }
        let name = match schema {
            Some(schema) => format!("{}.{}.{}", schema.as_str(), tbl.as_str(), column.as_str()),
            None => format!("{}.{}", tbl.as_str(), column.as_str()),
        };
        self.note_broken_name(format!("no such column: {name}"));
    }

    /// Notes the column name `column` without a table name, in an expression
    /// of a trigger command ([Self::in_command_expression]), when it names the
    /// table of the command, or a FROM item of an UPDATE, that gets the new
    /// name by its name ([ReadsRenamedTable::ByNameOnly]), and the renamed
    /// table does not have the column. As SQLite checks the trigger after the
    /// rename, the name then names no column, so the rename fails. A name in
    /// double quotes is then a string, as in SQLite, so it does not stop the
    /// rename.
    fn note_column_of_kept_table(&self, column: &ast::Name) {
        if !self.in_command_expression || self.kept_name.is_none() || column.quoted_with('"') {
            return;
        }
        let (Some(frame), Some(tables)) = (self.frame, self.tables) else {
            return;
        };
        let Some(renamed_columns) = tables.renamed().and_then(|table| table.columns.as_ref())
        else {
            return;
        };
        let column_name = normalize_ident(self.rules, column.as_str());
        let found = find_from_item(
            self.rules,
            std::iter::once(frame.items.as_slice()),
            None,
            None,
            &column_name,
        );
        if let FoundFromItem::Item(item) = found {
            if item.renamed_table == ReadsRenamedTable::ByNameOnly
                && !renamed_columns.contains(&column_name)
            {
                self.note_broken_name(format!("no such column: {}", column.as_str()));
            }
        }
    }

    /// Notes the column name `excluded.column` in the DO UPDATE of an upsert
    /// whose table gets the new name by its name
    /// ([Self::excluded_reads_kept_target]), when the renamed table does not
    /// have the column. `excluded` names the row of that table. So as SQLite
    /// checks the trigger after the rename, the name then names no column,
    /// and the rename fails. As in SQLite's lookupName, a FROM item in scope
    /// with the name `excluded`, as `z AS excluded` in a subquery, hides the
    /// row, so the name then names that item.
    fn note_excluded_column_of_kept_table(&self, tbl: &ast::Name, column: &ast::Name) {
        if !self.excluded_reads_kept_target || !same(self.rules, tbl.as_str(), "excluded") {
            return;
        }
        let qualifier = normalize_ident(self.rules, tbl.as_str());
        if self
            .frame
            .is_some_and(|frame| frame.has_item_named(&qualifier))
        {
            return;
        }
        let Some(renamed) = self.tables.and_then(TablesWithOldName::renamed) else {
            return;
        };
        let Some(renamed_columns) = renamed.columns.as_ref() else {
            return;
        };
        let column_name = normalize_ident(self.rules, column.as_str());
        let names_row_id =
            renamed.row_id && crate::translate::planner::ROWID_STRS.contains(&column_name.as_str());
        if !names_row_id && !renamed_columns.contains(&column_name) {
            self.note_broken_name(format!(
                "no such column: {}.{}",
                tbl.as_str(),
                column.as_str()
            ));
        }
    }

    /// Notes `error`, the error of a name that the rename breaks, when the
    /// walk has noted no other one, see [rewrite_trigger_table_refs].
    fn note_broken_name(&self, error: String) {
        let Some(kept_name) = self.kept_name else {
            return;
        };
        kept_name.borrow_mut().get_or_insert(error);
    }

    /// Whether the old name is `new` or `old`, which a trigger also gives to
    /// its rows.
    fn old_name_is_trigger_row(&self) -> bool {
        names_trigger_row(self.rules, self.old_tbl)
    }

    /// Whether the trigger has the row that the old name names, and the row
    /// has the column `column`, see [TriggerRowColumns].
    fn trigger_row_has_column(&self, column: &ast::Name) -> bool {
        let column = normalize_ident(self.rules, column.as_str());
        self.trigger_row_columns
            .is_some_and(|row_columns| row_columns.contains(&column))
    }

    fn renames_table_function(&self, name: &ast::QualifiedName) -> bool {
        self.new_qualifier.is_none() && self.renames_table(name)
    }

    fn rewrite_table(&self, name: &mut ast::QualifiedName) {
        match self.new_qualifier {
            Some(qualifier) => name.namespace = Some(ast::Name::exact(qualifier.to_owned())),
            None => name.name = self.new_name(),
        }
    }

    fn is_old_name(&self, name: &ast::Name) -> bool {
        same(self.rules, name.as_str(), self.old_tbl)
    }

    fn new_name(&self) -> ast::Name {
        ast::Name::exact(self.new_tbl.to_owned())
    }
}

/// Finds a CTE or a FROM item with the old name as its name or its alias, see
/// [TableRenameScope::has_old_name_items].
struct OldNameItems<'a> {
    rules: &'a dyn IdentRules,
    old_tbl: &'a str,
    found: bool,
}

impl crate::util::AstVisitor for OldNameItems<'_> {
    fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
        Ok(WalkControl::Continue)
    }

    fn enter_with(&mut self, with: &ast::With) {
        self.found |= with
            .ctes
            .iter()
            .any(|cte| same(self.rules, cte.tbl_name.as_str(), self.old_tbl));
    }

    fn select_table(&mut self, item: &ast::SelectTable) -> Result<()> {
        let (ast::SelectTable::Table(_, alias, _)
        | ast::SelectTable::TableCall(_, _, alias, _)
        | ast::SelectTable::Select { alias, .. }
        | ast::SelectTable::Sub(_, alias)) = item;
        self.found |= alias
            .as_ref()
            .is_some_and(|alias| same(self.rules, alias.name().as_str(), self.old_tbl));
        Ok(())
    }
}

fn rewrite_select_in_scope(select: &mut ast::Select, scope: TableRenameScope) {
    let scope = TableRenameScope {
        in_command_expression: false,
        ..scope
    };
    // The columns of the CTEs, as the view code finds them before the rename
    // changes the SELECT. Only a FROM item with the old name needs them, see
    // [TableRenameScope::item_of].
    let ctes = (select.with.is_some() && scope.has_old_name_items(select))
        .then(|| scope.cte_columns(select));
    let scope = match &ctes {
        Some(ctes) => scope.inside_ctes(ctes.as_ref()),
        None => scope,
    };
    let scope = select
        .with
        .as_ref()
        .map_or(scope, |with| scope.inside_with_clause(with));
    if let Some(with_clause) = &mut select.with {
        for cte in &mut with_clause.ctes {
            rewrite_select_in_scope(&mut cte.select, scope);
        }
    }
    // The ORDER BY of a SELECT without compounds reads the FROM items of that
    // SELECT.
    let frame = select
        .body
        .compounds
        .is_empty()
        .then(|| scope.select_frame(&select.body.select));
    let order_by_scope = match &frame {
        Some(frame) => scope
            .inside_one_select(&select.body.select)
            .with_frame(frame),
        None => scope,
    };
    rewrite_one_select_table_refs(&mut select.body.select, scope);
    for compound in &mut select.body.compounds {
        rewrite_one_select_table_refs(&mut compound.select, scope);
    }
    for col in &mut select.order_by {
        rewrite_expr_table_refs(&mut col.expr, order_by_scope);
    }
    if let Some(ref mut limit) = select.limit {
        rewrite_expr_table_refs(&mut limit.expr, scope);
        if let Some(ref mut offset) = limit.offset {
            rewrite_expr_table_refs(offset, scope);
        }
    }
}

fn rewrite_one_select_table_refs(one: &mut ast::OneSelect, scope: TableRenameScope) {
    let frame = scope.select_frame(one);
    let inner_scope = scope.inside_one_select(one).with_frame(&frame);
    match one {
        ast::OneSelect::Select {
            from,
            where_clause,
            columns,
            group_by,
            window_clause,
            distinctness,
        } => {
            if let Some(ref mut from) = from {
                rewrite_from_clause_table_refs(from, scope, &frame);
            }
            for window_def in window_clause {
                for expr in &mut window_def.window.partition_by {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
                for col in &mut window_def.window.order_by {
                    rewrite_expr_table_refs(&mut col.expr, inner_scope);
                }
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_expr_table_refs(wc, inner_scope);
            }
            for col in columns {
                match col {
                    ast::ResultColumn::Expr(ref mut expr, _) => {
                        rewrite_expr_table_refs(expr, inner_scope);
                    }
                    ast::ResultColumn::TableStar(ref mut name) => {
                        if inner_scope.renames_qualifier(name) {
                            *name = inner_scope.new_name();
                        }
                    }
                    ast::ResultColumn::Star => {}
                }
            }
            for expr in distinctness
                .iter_mut()
                .flat_map(|distinctness| distinctness.exprs_mut())
            {
                rewrite_expr_table_refs(expr, inner_scope);
            }
            if let Some(ref mut gb) = group_by {
                for expr in &mut gb.exprs {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
                if let Some(ref mut having) = gb.having {
                    rewrite_expr_table_refs(having, inner_scope);
                }
            }
        }
        ast::OneSelect::Values(rows) => {
            for row in rows {
                for expr in row {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
            }
        }
    }
}

/// Renames the table in `from`, a FROM clause in the scope `scope`. Its ON
/// terms, and the arguments of its table-valued functions, read the FROM
/// items of `frame`, see [TableRenameScope::table_of_name].
fn rewrite_from_clause_table_refs(
    from: &mut ast::FromClause,
    scope: TableRenameScope,
    frame: &ItemFrame,
) {
    let from_scope = scope.inside_from_clause(from).with_frame(frame);
    rewrite_select_table_entry_table_refs(&mut from.select, scope, from_scope);
    for join in &mut from.joins {
        rewrite_select_table_entry_table_refs(&mut join.table, scope, from_scope);
        if let Some(ast::JoinConstraint::On(ref mut expr)) = join.constraint {
            rewrite_expr_table_refs(expr, from_scope);
        }
    }
}

fn rewrite_select_table_entry_table_refs(
    st: &mut ast::SelectTable,
    scope: TableRenameScope,
    from_scope: TableRenameScope,
) {
    match st {
        ast::SelectTable::Table(ref mut name, _, _) => {
            if scope.renames_table(name) {
                scope.rewrite_table(name);
            }
        }
        ast::SelectTable::TableCall(ref mut name, ref mut args, _, _) => {
            if scope.renames_table_function(name) {
                name.name = scope.new_name();
            }
            for arg in args {
                rewrite_expr_table_refs(arg, from_scope);
            }
        }
        ast::SelectTable::Select {
            ref mut select,
            lateral,
            ..
        } => {
            rewrite_select_in_scope(select, if *lateral { from_scope } else { scope });
        }
        ast::SelectTable::Sub(ref mut from, _) => {
            let frame = scope.frame_of_from(from);
            rewrite_from_clause_table_refs(from, scope, &frame);
        }
    }
}

fn rewrite_expr_table_refs(expr: &mut ast::Expr, scope: TableRenameScope) {
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Qualified(tbl, column) => {
                    if !scope.rename_by_frames(None, tbl, column) {
                        scope.rename_column_table(None, tbl, column);
                        scope.note_kept_name(None, tbl, column);
                        scope.note_excluded_column_of_kept_table(tbl, column);
                    }
                }
                ast::Expr::DoublyQualified(schema, tbl, column) => {
                    if !scope.rename_by_frames(Some(schema), tbl, column) {
                        scope.rename_column_table(Some(schema), tbl, column);
                        scope.note_kept_name(Some(schema), tbl, column);
                    }
                }
                ast::Expr::Id(column) => scope.note_column_of_kept_table(column),
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    rewrite_select_in_scope(select, scope);
                }
                ast::Expr::InSelect { rhs, .. } => {
                    rewrite_select_in_scope(rhs, scope);
                }
                ast::Expr::InTable { rhs, .. } => {
                    if scope.renames_table(rhs) {
                        scope.rewrite_table(rhs);
                    }
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

fn rewrite_upsert_table_refs(upsert: &mut ast::Upsert, scope: TableRenameScope) {
    if let Some(ref mut index) = upsert.index {
        for target in &mut index.targets {
            rewrite_expr_table_refs(&mut target.expr, scope);
        }
        if let Some(ref mut wc) = index.where_clause {
            rewrite_expr_table_refs(wc, scope);
        }
    }
    if let ast::UpsertDo::Set {
        ref mut sets,
        ref mut where_clause,
    } = upsert.do_clause
    {
        let do_update_scope = scope.inside_do_update();
        for set in sets {
            rewrite_expr_table_refs(&mut set.expr, do_update_scope);
        }
        if let Some(ref mut wc) = where_clause {
            rewrite_expr_table_refs(wc, do_update_scope);
        }
    }
    if let Some(ref mut next) = upsert.next {
        rewrite_upsert_table_refs(next, scope);
    }
}

/// `item` and the items of the groups in parentheses in it, as
/// [RenameFromItem::nested] has them.
fn item_and_nested(item: &RenameFromItem) -> Box<dyn Iterator<Item = &RenameFromItem> + '_> {
    Box::new(std::iter::once(item).chain(item.nested.iter().flat_map(item_and_nested)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column `p REFERENCES <parent>(<parent_column>)`.
    fn column_referencing(parent: &str, parent_column: &str) -> ast::ColumnDefinition {
        ast::ColumnDefinition {
            col_name: ast::Name::exact("p".to_string()),
            col_type: None,
            constraints: vec![ast::NamedColumnConstraint {
                name: None,
                constraint: ast::ColumnConstraint::ForeignKey {
                    clause: ast::ForeignKeyClause {
                        tbl_name: ast::Name::exact(parent.to_string()),
                        columns: vec![ast::IndexedColumn {
                            col_name: ast::Name::from_string(parent_column),
                            collation_name: None,
                            order: None,
                        }],
                        args: vec![],
                    },
                    defer_clause: None,
                },
            }],
        }
    }

    fn parent_column(col: &ast::ColumnDefinition) -> &ast::Name {
        let ast::ColumnConstraint::ForeignKey { clause, .. } = &col.constraints[0].constraint
        else {
            unreachable!("the column has a FOREIGN KEY constraint");
        };
        &clause.columns[0].col_name
    }

    #[test]
    fn column_level_fk_rewrite_reports_a_changed_name() {
        // The table and the column match without regard to case.
        let mut col = column_referencing("T", "A");
        assert!(rewrite_column_level_fk_parent_columns_if_needed(
            crate::schema::ident::SqliteIdentRules::get(),
            &mut col,
            "t",
            "a",
            "b"
        ));
        assert_eq!(parent_column(&col).as_str(), "b");

        // A reference to another table or to another column does not change.
        for (parent, column) in [("u", "a"), ("t", "c")] {
            let mut col = column_referencing(parent, column);
            assert!(!rewrite_column_level_fk_parent_columns_if_needed(
                crate::schema::ident::SqliteIdentRules::get(),
                &mut col,
                "t",
                "a",
                "b"
            ));
            assert_eq!(parent_column(&col).as_str(), column);
        }

        // A name that is already the new name keeps its quotes.
        let mut col = column_referencing("t", "\"b\"");
        assert!(!rewrite_column_level_fk_parent_columns_if_needed(
            crate::schema::ident::SqliteIdentRules::get(),
            &mut col,
            "t",
            "b",
            "b"
        ));
        assert!(parent_column(&col).quoted_with('"'));
    }

    /// The first pass of `rewrite_column_level_fk_parent_columns_if_needed`
    /// and `rewrite_fk_parent_cols_if_self_ref` must find the same names. The
    /// result must be the result of the code before the first pass: rewrite a
    /// copy of the column, and keep the copy only when it is not equal to the
    /// column.
    #[test]
    fn column_level_fk_rewrite_gives_the_result_of_a_rewritten_copy() {
        let references = [
            ("t", "a"),
            ("T", "A"),
            ("t", "\"A\""),
            ("t", "\"b\""),
            ("t", "c"),
            ("u", "a"),
        ];
        for (parent, parent_col) in references {
            for (from, to) in [("a", "b"), ("a", "A"), ("b", "b")] {
                let col = column_referencing(parent, parent_col);
                let mut copy = col.clone();
                for cc in &mut copy.constraints {
                    if let ast::ColumnConstraint::ForeignKey { clause, .. } = &mut cc.constraint {
                        rewrite_fk_parent_cols_if_self_ref(
                            crate::schema::ident::SqliteIdentRules::get(),
                            clause,
                            "t",
                            from,
                            to,
                        );
                    }
                }
                let changed = copy != col;
                let expected = if changed { copy } else { col.clone() };

                let mut actual = col;
                let case = format!("REFERENCES {parent}({parent_col}), {from} -> {to}");
                assert_eq!(
                    rewrite_column_level_fk_parent_columns_if_needed(
                        crate::schema::ident::SqliteIdentRules::get(),
                        &mut actual,
                        "t",
                        from,
                        to
                    ),
                    changed,
                    "{case}"
                );
                // `==` ignores quotes, and the debug text shows them.
                assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{case}");
            }
        }
    }
}
