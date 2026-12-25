use crate::alloc::TursoIteratorExt;
use crate::ast;
use crate::namespace::NamespaceId;
use crate::schema::ident::{same, IdentRules};
use crate::schema::view::{
    columns_of_view, extract_cte_columns, extract_view_columns_with_source_names,
    takes_renamed_column_name, SourceSchemas, ViewColumnSchema, ViewTable,
};
use crate::translate::expand::{from_group, FromGroup};
use crate::translate::expr::{skip_parens_and_collate, walk_expr_mut, WalkControl};
use crate::translate::plan::{unqualified_column_sources, ColumnLookup, JoinInfo, JoinType};
use crate::util::normalize_ident;
use crate::{
    schema::{Column, Schema},
    LimboError, Result,
};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::cell::RefCell;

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
/// references.
pub(crate) fn rename_identifiers(
    rules: &dyn IdentRules,
    expr: &mut ast::Expr,
    from: &str,
    to: &str,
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
    /// table, which has the name `target_db_name`.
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
        )
    }

    /// The views of `view_namespace` of the schema of `schemas`, a namespace
    /// of the database `view_database`, that the rename of the column
    /// `old_column` of the table `target_table` of the database
    /// `target_db_name` to `new_column` changes, each with its name. The
    /// ALTER TABLE statement and the schema in memory rewrite the views with
    /// this function, so that they agree.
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
            )
            .map_err(|error| view_error_after_rename(view_name, error))?
            {
                rewrites.push((view_name.to_string(), rewritten));
            }
        }
        Ok(rewrites)
    }

    /// The error of the view `view_name` when the rename leaves a name of it
    /// without a column, or makes a name ambiguous, as SQLite's
    /// renameColumnParseError writes it: `error in view v after rename: ...`.
    /// Other errors stay as they are.
    fn view_error_after_rename(view_name: &str, error: LimboError) -> LimboError {
        match error {
            LimboError::UndefinedColumn(message)
                if message.starts_with("no such column: ")
                    || message.starts_with("ambiguous column name: ") =>
            {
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

                let sql_changed = self.rewrite_select(&mut select, &[], &ViewCtes::default())?;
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

                let new_sql = if sql_changed {
                    let new_stmt = ast::Stmt::CreateView {
                        temporary,
                        if_not_exists,
                        view_name,
                        columns: view_columns,
                        select: select.clone(),
                    };
                    new_stmt.to_string()
                } else {
                    view_sql.to_string()
                };

                Ok(Some(RewrittenView {
                    sql: new_sql,
                    select_stmt: select,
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
                    &select.with,
                    self.schemas,
                    &outer_ctes.columns,
                )?,
                items: outer_ctes.items.clone(),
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
                for cte in &with_clause.ctes {
                    let name = normalize_ident(self.rules(), cte.tbl_name.as_str());
                    let before_cols =
                        self.output_column_names(&cte.select, &cte.columns, false, &ctes)?;
                    let renamed_cols =
                        self.output_column_names(&cte.select, &cte.columns, true, &ctes)?;
                    ctes.items.insert(
                        name.clone(),
                        self.derived_item(&None, before_cols.clone(), &renamed_cols),
                    );
                    before.push((name, before_cols));
                }
                for (cte, (name, before_cols)) in with_clause.ctes.iter_mut().zip(before) {
                    // As a subquery in a FROM clause, the SELECT of a CTE
                    // reads the FROM items of the SELECTs around the SELECT
                    // of its WITH clause.
                    changed |= self.rewrite_select(&mut cte.select, outer_scopes, &ctes)?;
                    let after_cols =
                        self.output_column_names(&cte.select, &cte.columns, true, &ctes)?;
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
            let scope_sources = scope_index.and_then(|index| select_sources[index].as_ref());

            for (sorted_col, term) in select.order_by.iter_mut().zip(order_by_terms) {
                let index = match term {
                    Some(OrderByTerm::Kept) => continue,
                    Some(OrderByTerm::NewName) => {
                        rename_order_by_name(
                            &mut sorted_col.expr,
                            ast::Name::exact(self.new_column.to_string()),
                        );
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
                            &sorted_col.expr,
                        );
                    let checks_new_names =
                        std::mem::replace(&mut self.checks_new_names, term_checks_new_names);
                    // As in SQLite, a name of the term can name a result alias
                    // of its SELECT.
                    let term_scopes = with_alias_scope(aliases, outer_scopes);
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

            if let Some(sources) = scope_sources {
                if let Some(ref mut limit) = select.limit {
                    self.rewrite_expr(&mut limit.expr, sources, outer_scopes, &ctes, &mut changed)?;
                    if let Some(ref mut offset) = limit.offset {
                        self.rewrite_expr(offset, sources, outer_scopes, &ctes, &mut changed)?;
                    }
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
                    // columns can name a result alias.
                    let alias_scopes = with_alias_scope(aliases, outer_scopes);
                    let mut rewrite = |expr: &mut ast::Expr| {
                        self.rewrite_expr(expr, sources, &alias_scopes, ctes, changed)
                    };
                    if let Some(ref mut where_expr) = where_clause {
                        rewrite(where_expr)?;
                    }
                    if let Some(ref mut group_by) = group_by {
                        for expr in &mut group_by.exprs {
                            rewrite(expr)?;
                        }
                        if let Some(ref mut having_expr) = group_by.having {
                            rewrite(having_expr)?;
                        }
                    }
                    for window_def in window_clause {
                        for expr in &mut window_def.window.partition_by {
                            rewrite(expr)?;
                        }
                        for sorted in &mut window_def.window.order_by {
                            rewrite(&mut sorted.expr)?;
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
        /// term as a part of the WHERE clause.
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
            Ok(sources)
        }

        /// Rewrites `join`, a join of a FROM list whose items before it put
        /// `sources` in scope, and adds the sources of its item. Its ON term
        /// can name the result aliases `aliases`.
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
            match &mut join.constraint {
                Some(ast::JoinConstraint::On(expr)) => {
                    let on_scopes = with_alias_scope(aliases, outer_scopes);
                    self.rewrite_expr(expr, sources, &on_scopes, ctes, changed)?;
                }
                Some(ast::JoinConstraint::Using(cols)) => {
                    check_using_columns(self.rules(), cols, sources, &self.old_column_norm)?;
                }
                None => {}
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
                        return Ok(RenameFromItem {
                            qualifier,
                            renames_column: self.is_target(&table_name_norm, &databases),
                            renames_through_query: false,
                            natural: false,
                            databases,
                            columns: None,
                            join_info: None,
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
                        let renames_column = match self.rewrite_read_view(&location, &view.sql)? {
                            Some(rewritten) => {
                                before.len() == rewritten.columns.len()
                                    && takes_new_name(
                                        rules,
                                        &before,
                                        &names(&rewritten.columns),
                                        &self.old_column_norm,
                                    )
                            }
                            None => false,
                        };
                        return Ok(RenameFromItem {
                            qualifier,
                            databases: location.databases,
                            columns: Some(normalized_names(rules, &before)),
                            renames_column,
                            renames_through_query: renames_column,
                            natural: false,
                            join_info: None,
                        });
                    }
                    let columns =
                        schema
                            .get_table(location.namespace, &table_name_norm)
                            .map(|table| {
                                let names: Vec<String> = table
                                    .columns()
                                    .iter()
                                    .map(|column| column.name.clone())
                                    .collect();
                                normalized_names(rules, &names)
                            });
                    Ok(RenameFromItem {
                        qualifier,
                        renames_column: self.is_target(&table_name_norm, &location.databases),
                        renames_through_query: false,
                        natural: false,
                        databases: location.databases,
                        columns,
                        join_info: None,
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
                    self.rewrite_from_clause(from_clause, ctes, outer_scopes, None, changed)?;
                    let after_cols = self.column_names_of_from_clause(from_clause, true, ctes)?;
                    Ok(self.derived_item(alias, before_cols, &after_cols))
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
                    let columns = self
                        .schemas
                        .schema()
                        .get_table(self.namespace, &function)
                        .map(|table| {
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
                        renames_column: false,
                        renames_through_query: false,
                        natural: false,
                        join_info: None,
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
                renames_through_query: renames_column,
                natural: false,
                columns: Some(normalized_names(rules, &before)),
                join_info: None,
            }
        }

        fn column_names_of_from_clause(
            &self,
            from_clause: &ast::FromClause,
            apply_rename: bool,
            ctes: &ViewCtes,
        ) -> Result<Vec<String>> {
            let dummy_select = ast::Select {
                with: None,
                body: ast::SelectBody {
                    select: ast::OneSelect::Select {
                        distinctness: None,
                        columns: vec![ast::ResultColumn::Star],
                        from: Some(from_clause.clone()),
                        where_clause: None,
                        group_by: None,
                        window_clause: Vec::new(),
                    },
                    compounds: Vec::new(),
                },
                order_by: Vec::new(),
                limit: None,
            };
            self.output_column_names(&dummy_select, &[], apply_rename, ctes)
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
            // A column has the name of the column that it reads until the
            // names are made unique, so the rename finds it by that name.
            // As in SQLite, the new names are then made unique, so `a` and
            // `a:1` of `SELECT * FROM (SELECT b AS a FROM t) x, t` are `a` and
            // `q` after a rename of `t.a` to `q`.
            let mut view_columns = extract_view_columns_with_source_names(
                self.namespace,
                select,
                self.schemas,
                &ctes.columns,
            )?;
            if apply_rename {
                let is_target = |table: &ViewTable| {
                    self.is_target(
                        &table.name,
                        &self.table_databases(table.db_name.as_deref(), &table.name),
                    )
                };
                for index in 0..view_columns.columns.len() {
                    // A column that an alias or a column list names keeps
                    // its name, as `a` of `SELECT b AS a FROM t`. A column
                    // of a view that reads the renamed column takes the new
                    // name, as `a` of `SELECT * FROM v` when v has `t.a`.
                    if takes_renamed_column_name(
                        self.schemas,
                        self.namespace,
                        &view_columns.tables,
                        &view_columns.columns[index],
                        self.old_column,
                        &is_target,
                    ) {
                        view_columns.columns[index].column.name = self.new_column.to_string();
                    }
                }
            }
            view_columns.make_names_unique(self.rules());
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
            let is_new_column =
                self.checks_new_names && same(rules, column.as_str(), &self.new_column_norm);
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
            let FoundFromItem::Item(item) = found else {
                return Ok(false);
            };
            check_renamed_name(
                rules,
                &scopes,
                item,
                &name,
                &self.old_column_norm,
                &self.new_column_norm,
                &self.new_name_checks,
            )?;
            if !item.renames_column {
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

    fn normalized_names(rules: &dyn IdentRules, names: &[String]) -> HashSet<String> {
        names
            .iter()
            .map(|name| normalize_ident(rules, name))
            .collect()
    }
}

pub(crate) use rename_column_view::rewrite_views_in_schemas;
pub use rename_column_view::{rewrite_view_sql_for_column_rename, RewrittenView};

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

/// Update a column-level REFERENCES <tbl>(col,...) constraint
pub(crate) fn rewrite_column_references_if_needed(
    rules: &dyn IdentRules,
    col: &mut ast::ColumnDefinition,
    table: &str,
    from: &str,
    to: &str,
) -> Result<()> {
    for cc in &mut col.constraints {
        match &mut cc.constraint {
            ast::ColumnConstraint::ForeignKey { clause, .. } => {
                rewrite_fk_parent_cols_if_self_ref(rules, clause, table, from, to);
            }
            ast::ColumnConstraint::Check { expr, source } => {
                rename_identifiers(rules, expr, from, to);
                // The captured source text no longer matches the rewritten
                // expression.
                *source = None;
            }
            ast::ColumnConstraint::Generated { expr, .. } => {
                rename_identifiers(rules, expr, from, to);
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
/// command has the old name.
///
/// Returns the first column name that keeps the old name while it names the
/// table of a command that gets the new name, as `t.b` in `UPDATE t SET b =
/// 1 WHERE t.b = 1` of a TEMP trigger when the search of `t` finds a TEMP
/// table. As SQLite's lookupName finds it, such a name in a subquery of the
/// command names the table of the command too, unless a FROM item of the
/// command or of a subquery around the name has the old name. After the
/// rename, the name names no table of the command, and SQLite refuses the
/// rename.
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
) -> Option<String> {
    let kept_name = RefCell::new(None);
    let scope = TableRenameScope {
        unqualified_names_table,
        unqualified_targets_table,
        table_qualifiers,
        kept_name: Some(&kept_name),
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
        table_columns: row_columns.map(|columns| columns.table),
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
    /// The columns of the renamed table.
    pub(crate) table: &'a [String],
    /// The columns of the table of the trigger, None when they are not
    /// known.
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
            let target_scope = scope.inside_command_target(tbl_name);
            scope.rename_command_target(tbl_name);
            let expr_scope = from
                .as_ref()
                .map_or(target_scope, |from| target_scope.inside_from_clause(from));
            for set in sets {
                rewrite_expr_table_refs(&mut set.expr, expr_scope);
            }
            if let Some(ref mut from) = from {
                rewrite_from_clause_table_refs(from, scope);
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
            let target_scope = scope.inside_command_target(tbl_name);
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
            let target_scope = scope.inside_command_target(tbl_name);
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
    /// Whether the column of the item that has the name of the renamed
    /// column takes the new name: the renamed column itself, or a column of
    /// a view, subquery or CTE that reads it. A name of that column then
    /// takes the new name too.
    pub(crate) renames_column: bool,
    /// Whether the item gives the renamed column the new name through a
    /// view, a subquery or a CTE that reads it, and is not the renamed table
    /// itself. SQLite's rename does not change a name of such a column, see
    /// [check_renamed_name].
    pub(crate) renames_through_query: bool,
    /// Whether a NATURAL join adds the item to its FROM list. The join then
    /// merges the columns that the item shares with the items on its left,
    /// see [Self::set_join].
    pub(crate) natural: bool,
    /// The join that adds the item to its FROM list, see [Self::set_join].
    /// None for the first item of a FROM list, and for an item that no FROM
    /// list has, such as `excluded` of an upsert.
    pub(crate) join_info: Option<JoinInfo>,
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
/// has the column.
pub(crate) fn check_using_columns(
    rules: &dyn IdentRules,
    names: &[ast::Name],
    items: &[RenameFromItem],
    old_column: &str,
) -> Result<()> {
    let Some(name) = names
        .iter()
        .find(|name| same(rules, name.as_str(), old_column))
    else {
        return Ok(());
    };
    let Some((joined, left)) = items.split_last() else {
        return Ok(());
    };
    let loses_column = |item: &RenameFromItem| item.renames_column && item.has_column(old_column);
    let keeps_column = |item: &RenameFromItem| !item.renames_column && item.has_column(old_column);
    if loses_column(joined) || (left.iter().any(loses_column) && !left.iter().any(keeps_column)) {
        return Err(LimboError::UndefinedColumn(format!(
            "cannot join using column {} - column not present in both tables",
            name.as_str()
        )));
    }
    Ok(())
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
    /// The first name, as written, that the rename changes through a view, a
    /// subquery or a CTE. SQLite does not change such a name.
    renamed_through_query: std::cell::RefCell<Option<String>>,
    /// Whether a name of the new name reads another column after the
    /// rename, see [check_name_of_new_column].
    new_name_reads_another_column: std::cell::Cell<bool>,
}

impl NewNameChecks {
    /// Refuses the rename when it changes a name through a view, a subquery
    /// or a CTE, and a name of the new name then reads another column, as
    /// `d` in `SELECT (SELECT max(v.a + d) FROM v) FROM u` when the column
    /// `a` of the view `v` takes the name `d`. SQLite refuses such a rename,
    /// because it does not change `v.a`, which then names no column. When
    /// the rename changes no such name, SQLite accepts it, also when `d`
    /// then reads the column of `v`, and so does Turso.
    pub(crate) fn check(&self) -> Result<()> {
        match &*self.renamed_through_query.borrow() {
            Some(written) if self.new_name_reads_another_column.get() => Err(
                LimboError::UndefinedColumn(format!("no such column: {written}")),
            ),
            _ => Ok(()),
        }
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
/// that the rename changes, see [NewNameChecks::check].
pub(crate) fn check_renamed_name(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    item: &RenameFromItem,
    name: &RenamedName,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
    let no_such_column = || {
        Err(LimboError::UndefinedColumn(format!(
            "no such column: {}",
            name.written
        )))
    };
    if !item.renames_column {
        return Ok(());
    }
    if item.renames_into_used_name(old_column, new_column) {
        return no_such_column();
    }
    let (scope, index) =
        item_position(scopes, item).expect("find_from_item gives an item of the scopes");
    let renamed = renamed_scopes(rules, scopes, old_column, new_column);
    let renamed_scopes: Vec<&[RenameFromItem]> = renamed.iter().map(Vec::as_slice).collect();
    if item.renames_through_query
        && (joins_naturally_on(scopes[scope], index, old_column)
            || joins_naturally_on(renamed_scopes[scope], index, new_column))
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
        FoundFromItem::Ambiguous => Err(LimboError::UndefinedColumn(format!(
            "ambiguous column name: {new_column}"
        ))),
        FoundFromItem::Item(found)
            if item.renames_through_query
                && item_position(&renamed_scopes, found) != Some((scope, index)) =>
        {
            no_such_column()
        }
        FoundFromItem::Item(_) | FoundFromItem::NotFound => {
            if item.renames_through_query {
                checks
                    .renamed_through_query
                    .borrow_mut()
                    .get_or_insert_with(|| name.written.to_string());
            }
            Ok(())
        }
    }
}

/// Checks `name`, a name of the column `new_column` among `scopes`, as
/// [check_renamed_name] has them, in a rename of the column `old_column` to
/// `new_column`. Both column names are normalized. SQLite looks each name up
/// again after its rename, and refuses the rename when a name is then
/// ambiguous, as `c` in `SELECT c FROM t, w` when `w` has a column `c` and
/// the column `a` of `t` takes the name `c`. `checks` notes a name that then
/// reads another column, see [NewNameChecks::check].
pub(crate) fn check_name_of_new_column(
    rules: &dyn IdentRules,
    scopes: &[&[RenameFromItem]],
    name: &RenamedName,
    old_column: &str,
    new_column: &str,
    checks: &NewNameChecks,
) -> Result<()> {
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
    let reads_another_column = match (before, after) {
        // A name that was ambiguous before the rename read no column.
        (FoundFromItem::Ambiguous, _) | (_, FoundFromItem::NotFound) => false,
        (_, FoundFromItem::Ambiguous) => {
            return Err(LimboError::UndefinedColumn(format!(
                "ambiguous column name: {}",
                name.written
            )));
        }
        (FoundFromItem::Item(before), FoundFromItem::Item(after)) => {
            item_position(scopes, before) != item_position(&renamed_scopes, after)
        }
        (FoundFromItem::NotFound, FoundFromItem::Item(_)) => true,
    };
    if reads_another_column {
        checks.new_name_reads_another_column.set(true);
    }
    Ok(())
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
/// with `body` up among the FROM items, as it looks up the names of a WHERE
/// clause. A term that is the alias of a result column names that column,
/// as `c` in `SELECT w.c AS c FROM t, w ORDER BY c`. In a compound, SQLite
/// tries the term in each SELECT, and a lookup that fails only makes the
/// term match no column of that SELECT (resolveCompoundOrderBy).
pub(crate) fn order_by_term_looks_up_names(
    rules: &dyn IdentRules,
    body: &ast::SelectBody,
    term: &ast::Expr,
) -> bool {
    if !body.compounds.is_empty() {
        return false;
    }
    let (ast::OneSelect::Select { columns, .. }, ast::Expr::Id(name) | ast::Expr::Name(name)) =
        (&body.select, skip_parens_and_collate(term))
    else {
        return true;
    };
    !columns.iter().any(|column| {
        matches!(column, ast::ResultColumn::Expr(_, Some(alias))
            if alias.is_explicit() && same(rules, alias.name().as_str(), name.as_str()))
    })
}

/// The index of the scope of `item` in `scopes`, and the index of `item` in
/// that scope. None when no scope holds `item` itself.
fn item_position(scopes: &[&[RenameFromItem]], item: &RenameFromItem) -> Option<(usize, usize)> {
    scopes.iter().enumerate().find_map(|(scope_index, scope)| {
        scope
            .iter()
            .position(|candidate| std::ptr::eq(candidate, item))
            .map(|index| (scope_index, index))
    })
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

/// The items of `scope` after the rename of `old_column` to `new_column`,
/// both normalized: an item that gives the column the new name has it with
/// that name, and a NATURAL join merges the columns that its item then
/// shares with the items on its left. [check_using_columns] refuses a USING
/// clause that names the renamed column of an item that gives it the new
/// name, so a USING clause names the column with the new name here.
fn renamed_items(
    rules: &dyn IdentRules,
    scope: &[RenameFromItem],
    old_column: &str,
    new_column: &str,
) -> Vec<RenameFromItem> {
    let mut items: Vec<RenameFromItem> = scope.to_vec();
    for item in &mut items {
        if item.renames_column && item.has_column(old_column) {
            if let Some(columns) = &mut item.columns {
                columns.remove(old_column);
                columns.insert(new_column.to_string());
            }
        }
    }
    for index in 0..items.len() {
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
        } else {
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
pub(crate) fn find_from_item<'a>(
    rules: &dyn IdentRules,
    scopes: impl IntoIterator<Item = &'a [RenameFromItem]>,
    database: Option<&str>,
    qualifier: Option<&str>,
    column: &str,
) -> FoundFromItem<'a> {
    for scope in scopes {
        // The qualifiers choose the items first, as in lookupName, and the
        // rule of the merged columns decides between them.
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
        if found.ambiguous {
            return FoundFromItem::Ambiguous;
        }
        match found.sources.as_slice() {
            [] => {}
            &[(index, _)] => return FoundFromItem::Item(&scope[index]),
            _ => return FoundFromItem::Ambiguous,
        }
    }
    FoundFromItem::NotFound
}

/// The result aliases of a SELECT with the result columns `columns`, as one
/// FROM item without a name, or None when the SELECT gives no alias. As in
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
    (!aliases.is_empty()).then(|| RenameFromItem {
        qualifier: None,
        databases: Vec::new(),
        columns: Some(aliases),
        renames_column: false,
        renames_through_query: false,
        natural: false,
        join_info: None,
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
        // of the name keeps the name.
        let keeps_name = |qualifier: Option<&ast::Name>| {
            let qualifier = qualifier.map(|qualifier| normalize_ident(rules, qualifier.as_str()));
            scope.iter().any(|item| {
                qualifier
                    .as_deref()
                    .is_none_or(|qualifier| item.is_named(None, qualifier))
                    && item.has_column(name)
                    && !item.renames_column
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
        // A `*` has a column of each column of the FROM items that it reads.
        let star_column = |qualifier: Option<&ast::Name>| {
            let qualifier = qualifier.map(|qualifier| normalize_ident(rules, qualifier.as_str()));
            scope
                .iter()
                .find(|item| {
                    qualifier
                        .as_deref()
                        .is_none_or(|qualifier| item.is_named(None, qualifier))
                        && item.has_column(&name)
                })
                .map(|item| {
                    if item.renames_column {
                        OrderByTerm::NewName
                    } else {
                        OrderByTerm::Kept
                    }
                })
        };
        let by_name = columns.iter().find_map(|column| match column {
            ast::ResultColumn::Expr(_, Some(alias)) if alias.is_explicit() => {
                same(rules, alias.name().as_str(), &name).then_some(OrderByTerm::Kept)
            }
            ast::ResultColumn::Expr(..) => None,
            ast::ResultColumn::Star => star_column(None),
            ast::ResultColumn::TableStar(qualifier) => star_column(Some(qualifier)),
        });
        if by_name.is_some() {
            return by_name;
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
                term_source.as_ref().is_some_and(|(source, _)| {
                    scope[*source].is_named(None, &normalize_ident(rules, qualifier.as_str()))
                })
            }
        })
        .then_some(OrderByTerm::Select(index))
}

/// `expr` without the parentheses and COLLATE around it, and with each
/// column reference in one form for the FROM item of `scope` and the column
/// that it names. So two expressions that SQLite resolves to the same
/// columns compare equal. None when a column reference outside subqueries
/// names no FROM item of `scope`, or more than one.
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
            if let Some((source, column)) = order_by_column_source(rules, scope, e) {
                *e = ast::Expr::Qualified(
                    ast::Name::exact(source.to_string()),
                    ast::Name::exact(column),
                );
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

/// The FROM item of `scope` that the column reference `expr` names, as
/// [find_from_item] finds it, by its index, and the normalized name of the
/// column. None when `expr` is not a column reference, or when it names no
/// item of `scope`.
fn order_by_column_source(
    rules: &dyn IdentRules,
    scope: &[RenameFromItem],
    expr: &ast::Expr,
) -> Option<(usize, String)> {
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
    let source = scope
        .iter()
        .position(|candidate| std::ptr::eq(candidate, item))
        .expect("find_from_item finds an item of the scope");
    Some((source, column))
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
/// decides, the name `new_name`. The parentheses and COLLATE around the name
/// stay.
pub(crate) fn rename_order_by_name(term: &mut ast::Expr, new_name: ast::Name) {
    match term {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            rename_order_by_name(&mut exprs[0], new_name)
        }
        ast::Expr::Collate(inner, _) => rename_order_by_name(inner, new_name),
        ast::Expr::Id(name) | ast::Expr::Name(name) => *name = new_name,
        _ => crate::turso_assert!(false, "OrderByTerm::NewName decides only a name"),
    }
}

/// The new text and the new SELECT of the view `view` after the table
/// `normalized_from` gets the name `to`, or None when the view does not
/// name the table. `unqualified_names_table` says whether a name without a
/// qualifier names the table, and `table_qualifiers` are the qualifiers
/// that name the table's database or namespace, or None for any qualifier.
pub(crate) fn rewrite_view_for_table_rename(
    rules: &dyn IdentRules,
    view: ast::Stmt,
    normalized_from: &str,
    to: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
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

/// Renames the table `old_tbl` of a namespace to `new_tbl` in `select`, the
/// body of a view. A name written without a qualifier is the table only when
/// `unqualified_names_table`, that is, when the view is in the table's
/// namespace; a qualified name is the table only when its qualifier is one
/// of `table_qualifiers`, the names of the table's database or namespace,
/// or for any qualifier when `table_qualifiers` is None.
fn rewrite_select_namespace_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    old_tbl: &str,
    new_tbl: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
) {
    rewrite_select_in_scope(
        select,
        TableRenameScope {
            unqualified_names_table,
            table_qualifiers,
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
    /// Whether a column qualifier with the old name and a database name, as
    /// `temp.t` in `temp.t.c`, can be the table. As in SQLite, it is not the
    /// table when the FROM item that it names has the old name as its alias,
    /// as `temp.t AS t`, see [Self::schema_qualifier_target].
    schema_qualifier_is_table: bool,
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
    table_columns: Option<&'a [String]>,
    /// The columns of the row of the trigger with the old name, when the
    /// trigger has such a row, see [Self::column_names_table].
    trigger_row_columns: Option<&'a [String]>,
    /// Whether the SELECT or the command of a name has the FROM item or the
    /// table of the command that a qualifier with the old name names, see
    /// [Self::column_names_table].
    qualifier_item_is_local: bool,
}

impl<'a> TableRenameScope<'a> {
    fn new(rules: &'a dyn IdentRules, old_tbl: &'a str, new_tbl: &'a str) -> Self {
        Self {
            rules,
            old_tbl,
            new_tbl,
            table_is_visible: true,
            qualifier_is_table: true,
            schema_qualifier_is_table: true,
            unqualified_names_table: true,
            unqualified_targets_table: true,
            table_qualifiers: None,
            new_qualifier: None,
            qualifier_is_kept_target: false,
            kept_name: None,
            table_columns: None,
            trigger_row_columns: None,
            qualifier_item_is_local: false,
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
        let scope = match self.qualifier_target_in_from_clause(from) {
            Some(qualifier_is_table) => Self {
                qualifier_is_table,
                qualifier_is_kept_target: false,
                qualifier_item_is_local: true,
                ..self
            },
            None => self,
        };
        match scope.schema_qualifier_target_in_from_clause(from) {
            Some(schema_qualifier_is_table) => Self {
                schema_qualifier_is_table,
                ..scope
            },
            None => scope,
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

    /// The scope in the DO UPDATE clause of an upsert. As in SQLite's
    /// lookupName, a qualifier `excluded` there that names no FROM item names
    /// the row that the INSERT did not insert. So a qualifier `excluded` that
    /// keeps the old name while the table of the command gets the new name
    /// names that row after the rename, and does not break.
    fn inside_do_update(self) -> Self {
        if same(self.rules, self.old_tbl, "excluded") {
            Self {
                qualifier_is_kept_target: false,
                ..self
            }
        } else {
            self
        }
    }

    fn qualifier_target_in_from_clause(&self, from: &ast::FromClause) -> Option<bool> {
        std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|join| join.table.as_ref()))
            .find_map(|table| self.qualifier_target(table))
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

    /// What a column qualifier with the old name and a database name of the
    /// table names among the items of `from`, as SQLite's lookupName finds
    /// it: Some(true) for the table, Some(false) for an item with the old
    /// name as its alias, and None when no item has the old name. Such a
    /// qualifier does not name a subquery. The database of an item with an
    /// alias and no database name is not known here. Such an item counts
    /// only when no item is the table, because both cannot have the name.
    fn schema_qualifier_target_in_from_clause(&self, from: &ast::FromClause) -> Option<bool> {
        let mut target = None;
        for table in std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|join| join.table.as_ref()))
        {
            match self.schema_qualifier_target(table) {
                Some(true) => return Some(true),
                Some(false) => target = Some(false),
                None => {}
            }
        }
        target
    }

    fn schema_qualifier_target(&self, table: &ast::SelectTable) -> Option<bool> {
        match table {
            ast::SelectTable::Table(name, Some(alias), _)
            | ast::SelectTable::TableCall(name, _, Some(alias), _) => (self
                .is_old_name(alias.name())
                && name
                    .namespace
                    .as_ref()
                    .is_none_or(|qualifier| self.qualifier_names_table_namespace(qualifier)))
            .then_some(false),
            ast::SelectTable::Table(name, None, _)
            | ast::SelectTable::TableCall(name, _, None, _) => {
                self.renames_table(name).then_some(true)
            }
            ast::SelectTable::Select { .. } | ast::SelectTable::Sub(_, Some(_)) => None,
            ast::SelectTable::Sub(from, None) => self.schema_qualifier_target_in_from_clause(from),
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
    /// the renamed table, as SQLite does. With a list of qualifiers, the
    /// schema name of `schema.tbl.col` decides which table it names, also
    /// when the FROM clause first names a table of another database with the
    /// same name, as `main.t` in `FROM main.t JOIN temp.t`, unless `tbl` is
    /// the alias of the item. A scope without a list of qualifiers takes any
    /// schema name: SQLite binds a CHECK or an index WHERE to its own table
    /// whatever the schema name is.
    fn rename_column_table(
        &self,
        schema: Option<&ast::Name>,
        tbl: &mut ast::Name,
        column: &ast::Name,
    ) {
        let names_table = match (schema, self.table_qualifiers) {
            (Some(schema), Some(_)) => {
                self.new_qualifier.is_none()
                    && self.schema_qualifier_is_table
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
    /// the old name is also the name of a row of the trigger. As SQLite's
    /// lookupName finds it, the item has only its own columns. In each
    /// SELECT, the row of the trigger comes after the items of that SELECT,
    /// and before the items of the SELECTs around it. So `new.a` in `UPDATE
    /// new SET x = new.a` names the row when the table `new` has no column
    /// `a`, and `new.x` in `(SELECT new.x) FROM new` names the row when the
    /// row has a column `x`. A name of the rowid that is no column of the
    /// table names the row.
    fn column_names_table(&self, column: &ast::Name) -> bool {
        let Some(table_columns) = self.table_columns else {
            return true;
        };
        let column = normalize_ident(self.rules, column.as_str());
        let row_has_column = self
            .trigger_row_columns
            .is_some_and(|row_columns| row_columns.contains(&column));
        table_columns.contains(&column) && (self.qualifier_item_is_local || !row_has_column)
    }

    /// Notes the column name `[schema.]tbl.column` when it keeps the old name
    /// while it names the table of a trigger command that gets the new name.
    /// The name then names no table of the command after the rename.
    fn note_kept_name(&self, schema: Option<&ast::Name>, tbl: &ast::Name, column: &ast::Name) {
        let Some(kept_name) = self.kept_name else {
            return;
        };
        // As in SQLite's lookupName, a qualifier `new` or `old` of a trigger
        // that names no FROM item names the row of the trigger. So it does
        // not break when the table of the command gets the new name.
        if !self.qualifier_is_kept_target
            || !self.is_old_name(tbl)
            || self.old_name_is_trigger_row()
        {
            return;
        }
        let mut kept_name = kept_name.borrow_mut();
        if kept_name.is_none() {
            *kept_name = Some(match schema {
                Some(schema) => format!("{}.{}.{}", schema.as_str(), tbl.as_str(), column.as_str()),
                None => format!("{}.{}", tbl.as_str(), column.as_str()),
            });
        }
    }

    /// Whether the old name is `new` or `old`, which a trigger also gives to
    /// its rows.
    fn old_name_is_trigger_row(&self) -> bool {
        names_trigger_row(self.rules, self.old_tbl)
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

fn rewrite_select_in_scope(select: &mut ast::Select, scope: TableRenameScope) {
    let scope = select
        .with
        .as_ref()
        .map_or(scope, |with| scope.inside_with_clause(with));
    if let Some(with_clause) = &mut select.with {
        for cte in &mut with_clause.ctes {
            rewrite_select_in_scope(&mut cte.select, scope);
        }
    }
    let order_by_scope = if select.body.compounds.is_empty() {
        scope.inside_one_select(&select.body.select)
    } else {
        scope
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
    let inner_scope = scope.inside_one_select(one);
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
                rewrite_from_clause_table_refs(from, scope);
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

fn rewrite_from_clause_table_refs(from: &mut ast::FromClause, scope: TableRenameScope) {
    let from_scope = scope.inside_from_clause(from);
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
            rewrite_from_clause_table_refs(from, scope);
        }
    }
}

fn rewrite_expr_table_refs(expr: &mut ast::Expr, scope: TableRenameScope) {
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Qualified(tbl, column) => {
                    scope.rename_column_table(None, tbl, column);
                    scope.note_kept_name(None, tbl, column);
                }
                ast::Expr::DoublyQualified(schema, tbl, column) => {
                    scope.rename_column_table(Some(schema), tbl, column);
                    scope.note_kept_name(Some(schema), tbl, column);
                }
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
