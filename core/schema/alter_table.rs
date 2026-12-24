use crate::alloc::TursoIteratorExt;
use crate::ast;
use crate::namespace::NamespaceId;
use crate::schema::ident::{same, IdentRules};
use crate::schema::view::{
    extract_view_columns, takes_renamed_column_name, SourceSchemas, ViewColumnSchema, ViewTable,
};
use crate::translate::expand::{from_group, FromGroup};
use crate::translate::expr::{skip_parens_and_collate, walk_expr_mut, WalkControl};
use crate::util::normalize_ident;
use crate::{
    schema::{Column, Schema},
    LimboError, Result,
};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};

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
        let local_qualifiers =
            std::iter::once(normalize_ident(schema.ident_rules(), target_db_name))
                .chain(
                    schema
                        .namespace_name(namespace)
                        .map(|name| normalize_ident(schema.ident_rules(), name)),
                )
                .collect();
        ViewColumnRename {
            dialect,
            schema,
            namespace,
            target_table_norm: normalize_ident(schema.ident_rules(), target_table),
            local_qualifiers,
            old_column,
            old_column_norm: normalize_ident(schema.ident_rules(), old_column),
            new_column,
            visiting_views: HashSet::default(),
        }
        .rewrite_view_sql(view_sql)
    }

    /// A FROM item of a SELECT that a view body reads, as the rename sees it.
    #[derive(Clone)]
    struct ViewSourceInfo {
        qualifiers: Vec<String>,
        columns_before: HashSet<String>,
        /// Whether `columns_before` has all the columns of the item. The
        /// rename does not know the columns of a table-valued function, or
        /// of a table that the schema does not have.
        columns_known: bool,
        rename_map: HashMap<String, String>,
        is_target_table: bool,
        db_name: Option<String>,
    }

    impl ViewSourceInfo {
        /// Whether `qualifier` names this source, when the names in
        /// `local_qualifiers` name this database.
        fn matches_qualified(&self, qualifier: &str, local_qualifiers: &[String]) -> bool {
            self.qualifiers.iter().any(|q| q == qualifier)
                && self
                    .db_name
                    .as_deref()
                    .is_none_or(|db| local_qualifiers.iter().any(|qualifier| qualifier == db))
        }

        /// Whether `qualifier.column` names a column of this source, where
        /// `column` is normalized. As SQLite's lookupName finds a name, a
        /// source that `qualifier` names but that has no column `column`
        /// does not hide another source. So in
        /// `SELECT (SELECT x.a FROM w AS x) FROM t AS x`, where w has no
        /// column a, `x.a` names the column of `t AS x`. A source whose
        /// columns are not known can have the column.
        fn names_column(&self, qualifier: &str, local_qualifiers: &[String], column: &str) -> bool {
            self.matches_qualified(qualifier, local_qualifiers)
                && (!self.columns_known || self.columns_before.contains(column))
        }
    }

    /// The FROM items of one SELECT of a view body, for
    /// [resolve_order_by_term].
    struct ViewOrderByScope<'a> {
        sources: &'a [ViewSourceInfo],
        /// The qualifiers that name this database, as
        /// [ViewColumnRename::local_qualifiers] has them.
        local_qualifiers: &'a [String],
    }

    impl OrderByScope for ViewOrderByScope<'_> {
        fn source_count(&self) -> usize {
            self.sources.len()
        }

        fn has_column(&self, source: usize, column: &str) -> bool {
            self.sources[source].columns_before.contains(column)
        }

        fn is_named(&self, source: usize, database: Option<&str>, qualifier: &str) -> bool {
            let source = &self.sources[source];
            match database {
                None => source.matches_qualified(qualifier, self.local_qualifiers),
                Some(database) => {
                    self.local_qualifiers.iter().any(|local| local == database)
                        && source.matches_qualified(qualifier, &[database.to_string()])
                }
            }
        }

        fn renames_column(&self, source: usize) -> bool {
            let source = &self.sources[source];
            // The rename map of a source has no key but the renamed column.
            source.is_target_table || !source.rename_map.is_empty()
        }
    }

    /// The rename of the column `old_column` of the table `target_table` to
    /// `new_column` in the SQL of a view, and in the views that view reads.
    struct ViewColumnRename<'a> {
        dialect: &'a dyn crate::dialect::Dialect,
        schema: &'a Schema,
        /// The namespace of the view being rewritten.
        namespace: NamespaceId,
        target_table_norm: String,
        /// The qualifiers that name this database in the view body: the
        /// database's name, and the name of the view's namespace when the
        /// namespace is stored, since a bound body qualifies tables with it.
        local_qualifiers: Vec<String>,
        old_column: &'a str,
        old_column_norm: String,
        new_column: &'a str,
        /// The views whose SQL is being rewritten, to refuse a view that is
        /// defined through itself.
        visiting_views: HashSet<String>,
    }

    impl ViewColumnRename<'_> {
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

            let current_view_name =
                normalize_ident(self.schema.ident_rules(), view_name.name.as_str());
            if !self.visiting_views.insert(current_view_name.clone()) {
                return Err(LimboError::ParseError(format!(
                    "view {current_view_name} is circularly defined"
                )));
            }

            let rewrite_result = (|| -> Result<Option<RewrittenView>> {
                let original_columns = self
                    .output_columns(&select, &view_columns, false)?
                    .flat_columns()?;

                let sql_changed = self.rewrite_select(&mut select, &[])?;

                let final_columns: crate::alloc::Vec<Column> = self
                    .output_columns(&select, &view_columns, true)?
                    .columns
                    .into_iter()
                    .map(|vc| vc.column)
                    .try_collect()
                    .expect(crate::alloc::ALLOC_ERR_MSG);

                let columns_changed = !columns_equivalent(
                    self.schema.ident_rules(),
                    &original_columns,
                    &final_columns,
                );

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
            self.visiting_views.remove(&current_view_name);
            rewrite_result
        }

        fn rewrite_select(
            &mut self,
            select: &mut ast::Select,
            outer_scopes: &[&[ViewSourceInfo]],
        ) -> Result<bool> {
            let mut changed = false;

            let mut ctes: HashMap<String, ViewSourceInfo> = HashMap::default();
            if let Some(ref mut with_clause) = select.with {
                for cte in &mut with_clause.ctes {
                    let before_cols = self.output_column_names(&cte.select, &cte.columns, false)?;
                    changed |= self.rewrite_select(&mut cte.select, &[])?;
                    let after_cols = self.output_column_names(&cte.select, &cte.columns, true)?;
                    ctes.insert(
                        normalize_ident(self.schema.ident_rules(), cte.tbl_name.as_str()),
                        self.derived_source(&None, before_cols, &after_cols),
                    );
                }
            }

            // The sources of each SELECT of the compound, in order. The FROM
            // clauses come first, so that the ORDER BY terms resolve with the
            // result columns from before the rename changes them.
            let mut select_sources = Vec::with_capacity(1 + select.body.compounds.len());
            for one_select in one_selects_mut(&mut select.body) {
                select_sources.push(self.rewrite_from_of(
                    one_select,
                    &ctes,
                    outer_scopes,
                    &mut changed,
                )?);
            }
            let order_by_terms: Vec<Option<OrderByTerm>> = {
                let scopes: Vec<Option<ViewOrderByScope>> = select_sources
                    .iter()
                    .map(|sources| {
                        sources.as_deref().map(|sources| ViewOrderByScope {
                            sources,
                            local_qualifiers: &self.local_qualifiers,
                        })
                    })
                    .collect();
                select
                    .order_by
                    .iter()
                    .map(|sorted_col| {
                        resolve_order_by_term(
                            self.schema.ident_rules(),
                            &select.body,
                            &scopes,
                            &sorted_col.expr,
                            self.old_column,
                        )
                    })
                    .collect()
            };
            for (one_select, sources) in one_selects_mut(&mut select.body).zip(&select_sources) {
                self.rewrite_one_select_exprs(
                    one_select,
                    sources.as_deref(),
                    outer_scopes,
                    &mut changed,
                )?;
            }
            let scope_sources = select_sources.iter().flatten().next();

            for (sorted_col, term) in select.order_by.iter_mut().zip(order_by_terms) {
                let sources = match term {
                    Some(OrderByTerm::Kept) => continue,
                    Some(OrderByTerm::NewName) => {
                        rename_order_by_name(
                            &mut sorted_col.expr,
                            ast::Name::exact(self.new_column.to_string()),
                        );
                        changed = true;
                        continue;
                    }
                    Some(OrderByTerm::Select(index)) => select_sources[index].as_ref(),
                    None => scope_sources,
                };
                if let Some(sources) = sources {
                    self.rewrite_expr(&mut sorted_col.expr, sources, outer_scopes, &mut changed)?;
                }
            }

            if let Some(sources) = scope_sources {
                if let Some(ref mut limit) = select.limit {
                    self.rewrite_expr(&mut limit.expr, sources, outer_scopes, &mut changed)?;
                    if let Some(ref mut offset) = limit.offset {
                        self.rewrite_expr(offset, sources, outer_scopes, &mut changed)?;
                    }
                }
            }

            Ok(changed)
        }

        /// Rewrites the FROM clause of `one_select`, and returns its FROM
        /// items, or None for a VALUES.
        fn rewrite_from_of(
            &mut self,
            one_select: &mut ast::OneSelect,
            ctes: &HashMap<String, ViewSourceInfo>,
            outer_scopes: &[&[ViewSourceInfo]],
            changed: &mut bool,
        ) -> Result<Option<Vec<ViewSourceInfo>>> {
            match one_select {
                ast::OneSelect::Select { from, .. } => Ok(Some(match from {
                    Some(from_clause) => {
                        self.rewrite_from_clause(from_clause, ctes, outer_scopes, changed)?
                    }
                    None => Vec::new(),
                })),
                ast::OneSelect::Values(_) => Ok(None),
            }
        }

        /// Rewrites the expressions of `one_select` outside its FROM clause,
        /// with the FROM items `sources` that [Self::rewrite_from_of] gave.
        fn rewrite_one_select_exprs(
            &mut self,
            one_select: &mut ast::OneSelect,
            sources: Option<&[ViewSourceInfo]>,
            outer_scopes: &[&[ViewSourceInfo]],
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
                    let mut rewrite = |expr: &mut ast::Expr| {
                        self.rewrite_expr(expr, sources, outer_scopes, changed)
                    };
                    for col in columns {
                        if let ast::ResultColumn::Expr(expr, _) = col {
                            rewrite(expr)?;
                        }
                    }
                    if let Some(ref mut where_expr) = where_clause {
                        rewrite(where_expr)?;
                    }
                    for expr in distinctness
                        .iter_mut()
                        .flat_map(|distinctness| distinctness.exprs_mut())
                    {
                        rewrite(expr)?;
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
                            self.rewrite_expr(expr, &[], outer_scopes, changed)?;
                        }
                    }
                }
            }
            Ok(())
        }

        fn rewrite_from_clause(
            &mut self,
            from_clause: &mut ast::FromClause,
            ctes: &HashMap<String, ViewSourceInfo>,
            outer_scopes: &[&[ViewSourceInfo]],
            changed: &mut bool,
        ) -> Result<Vec<ViewSourceInfo>> {
            let mut sources = Vec::new();
            self.rewrite_from_item(
                &mut from_clause.select,
                true,
                &mut sources,
                ctes,
                outer_scopes,
                changed,
            )?;
            for join in &mut from_clause.joins {
                self.rewrite_join(join, &mut sources, ctes, outer_scopes, changed)?;
            }
            Ok(sources)
        }

        /// Rewrites `join`, a join of a FROM list whose items before it put
        /// `sources` in scope, and adds the sources of its item.
        fn rewrite_join(
            &mut self,
            join: &mut ast::JoinedSelectTable,
            sources: &mut Vec<ViewSourceInfo>,
            ctes: &HashMap<String, ViewSourceInfo>,
            outer_scopes: &[&[ViewSourceInfo]],
            changed: &mut bool,
        ) -> Result<()> {
            self.rewrite_from_item(&mut join.table, false, sources, ctes, outer_scopes, changed)?;
            match &mut join.constraint {
                Some(ast::JoinConstraint::On(expr)) => {
                    self.rewrite_expr(expr, sources, outer_scopes, changed)?;
                }
                Some(ast::JoinConstraint::Using(cols)) => {
                    let (right_source, left_sources) = sources
                        .split_last()
                        .expect("sources should include the right-hand side join source");
                    *changed |= self.rewrite_using_columns(cols, left_sources, right_source);
                }
                None => {}
            }
            Ok(())
        }

        /// Rewrites the FROM item `select_table`, and adds the sources that it
        /// puts in scope to `sources`. A group in parentheses puts its items
        /// in scope as the planner reads it ([from_group]), so in
        /// `FROM (t)`, the name `t` names the table. `starts_list` is true
        /// for the first item of its FROM list.
        fn rewrite_from_item(
            &mut self,
            select_table: &mut ast::SelectTable,
            starts_list: bool,
            sources: &mut Vec<ViewSourceInfo>,
            ctes: &HashMap<String, ViewSourceInfo>,
            outer_scopes: &[&[ViewSourceInfo]],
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
                        changed,
                    )?;
                    for join in &mut from.joins {
                        self.rewrite_join(join, sources, ctes, outer_scopes, changed)?;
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
                    let mut source =
                        self.rewrite_select_table(item, sources, ctes, outer_scopes, changed)?;
                    let table_name = match &*item {
                        ast::SelectTable::Table(name, _, _) => Some(normalize_ident(
                            self.schema.ident_rules(),
                            name.name.as_str(),
                        )),
                        _ => None,
                    };
                    source.qualifiers =
                        item_qualifiers(self.schema.ident_rules(), &alias, table_name);
                    sources.push(source);
                }
                Some(FromGroup::Nested) | None => {
                    let source = self.rewrite_select_table(
                        select_table,
                        sources,
                        ctes,
                        outer_scopes,
                        changed,
                    )?;
                    sources.push(source);
                }
            }
            Ok(())
        }

        fn rewrite_select_table(
            &mut self,
            select_table: &mut ast::SelectTable,
            visible_sources: &[ViewSourceInfo],
            ctes: &HashMap<String, ViewSourceInfo>,
            outer_scopes: &[&[ViewSourceInfo]],
            changed: &mut bool,
        ) -> Result<ViewSourceInfo> {
            match select_table {
                ast::SelectTable::Table(tbl_name, alias, _) => {
                    let table_name_norm =
                        normalize_ident(self.schema.ident_rules(), tbl_name.name.as_str());
                    let table_db_norm = tbl_name
                        .namespace
                        .as_ref()
                        .map(|db| normalize_ident(self.schema.ident_rules(), db.as_str()));
                    // An alias hides the name of the table, as in SQLite: with
                    // `t AS k`, only `k.a` names the column, and `t.a` names a
                    // column of another FROM item `t`.
                    let qualifiers = item_qualifiers(
                        self.schema.ident_rules(),
                        alias,
                        Some(table_name_norm.clone()),
                    );
                    if table_db_norm.is_none() {
                        if let Some(cte) = ctes.get(&table_name_norm) {
                            return Ok(ViewSourceInfo {
                                qualifiers,
                                ..cte.clone()
                            });
                        }
                    }

                    let is_local = self.is_local(table_db_norm.as_deref());

                    if is_local {
                        if let Some(view) = self.schema.get_view(self.namespace, &table_name_norm) {
                            let columns_before = view
                                .columns
                                .iter()
                                .map(|col| normalize_ident(self.schema.ident_rules(), &col.name))
                                .collect();

                            let rename_map = match self.rewrite_view_sql(&view.sql)? {
                                Some(rewritten) => build_rename_map_from_columns(
                                    self.schema.ident_rules(),
                                    &view.columns,
                                    &rewritten.columns,
                                    &self.old_column_norm,
                                ),
                                None => HashMap::default(),
                            };

                            return Ok(ViewSourceInfo {
                                qualifiers,
                                columns_before,
                                columns_known: true,
                                rename_map,
                                is_target_table: false,
                                db_name: table_db_norm,
                            });
                        }
                    }
                    let is_target = self.is_target(&table_name_norm, table_db_norm.as_deref());
                    let columns = is_local
                        .then(|| {
                            table_source_columns(self.schema, self.namespace, &table_name_norm)
                        })
                        .flatten();

                    Ok(ViewSourceInfo {
                        qualifiers,
                        columns_known: columns.is_some(),
                        columns_before: columns
                            .unwrap_or_default()
                            .into_iter()
                            .map(|c| normalize_ident(self.schema.ident_rules(), &c))
                            .collect(),
                        rename_map: HashMap::default(),
                        is_target_table: is_target,
                        db_name: table_db_norm,
                    })
                }
                ast::SelectTable::Select {
                    select,
                    alias,
                    lateral,
                    ..
                } => {
                    let before_cols = self.output_column_names(select, &[], false)?;
                    let lateral_scopes: Vec<&[ViewSourceInfo]> = if *lateral {
                        std::iter::once(visible_sources)
                            .chain(outer_scopes.iter().copied())
                            .collect()
                    } else {
                        Vec::new()
                    };
                    *changed |= self.rewrite_select(select, &lateral_scopes)?;
                    let after_cols = self.output_column_names(select, &[], true)?;
                    Ok(self.derived_source(alias, before_cols, &after_cols))
                }
                ast::SelectTable::Sub(from_clause, alias) => {
                    let before_cols = self.column_names_of_from_clause(from_clause, false)?;
                    self.rewrite_from_clause(from_clause, ctes, outer_scopes, changed)?;
                    let after_cols = self.column_names_of_from_clause(from_clause, true)?;
                    Ok(self.derived_source(alias, before_cols, &after_cols))
                }
                ast::SelectTable::TableCall(_, args, alias, _) => {
                    for arg in args {
                        self.rewrite_expr(arg, visible_sources, outer_scopes, changed)?;
                    }
                    Ok(ViewSourceInfo {
                        qualifiers: alias_qualifiers(self.schema.ident_rules(), alias),
                        columns_before: HashSet::default(),
                        columns_known: false,
                        rename_map: HashMap::default(),
                        is_target_table: false,
                        db_name: None,
                    })
                }
            }
        }

        /// The source of a subquery, a parenthesized FROM clause or a CTE
        /// whose output columns are `before` before the rename and `after`
        /// after it.
        fn derived_source(
            &self,
            alias: &Option<ast::As>,
            before: Vec<String>,
            after: &[String],
        ) -> ViewSourceInfo {
            ViewSourceInfo {
                qualifiers: alias_qualifiers(self.schema.ident_rules(), alias),
                rename_map: build_rename_map(
                    self.schema.ident_rules(),
                    &before,
                    after,
                    &self.old_column_norm,
                ),
                columns_before: before
                    .into_iter()
                    .map(|c| normalize_ident(self.schema.ident_rules(), &c))
                    .collect(),
                columns_known: true,
                is_target_table: false,
                db_name: None,
            }
        }

        fn column_names_of_from_clause(
            &self,
            from_clause: &ast::FromClause,
            apply_rename: bool,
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
            self.output_column_names(&dummy_select, &[], apply_rename)
        }

        /// The names of the output columns of `select`; see [Self::output_columns].
        fn output_column_names(
            &self,
            select: &ast::Select,
            explicit: &[ast::IndexedColumn],
            apply_rename: bool,
        ) -> Result<Vec<String>> {
            Ok(self
                .output_columns(select, explicit, apply_rename)?
                .columns
                .into_iter()
                .map(|vc| vc.column.name)
                .collect())
        }

        /// The output columns of `select`, named by `explicit` where it has a
        /// name. With `apply_rename`, a column that is the renamed column of
        /// the target table has the new name.
        fn output_columns(
            &self,
            select: &ast::Select,
            explicit: &[ast::IndexedColumn],
            apply_rename: bool,
        ) -> Result<ViewColumnSchema> {
            let mut view_columns = extract_view_columns(self.namespace, select, self.schema)?;
            if apply_rename {
                let is_target =
                    |table: &ViewTable| self.is_target(&table.name, table.db_name.as_deref());
                for index in 0..view_columns.columns.len() {
                    // A column that an alias or a column list names keeps
                    // its name, as `a` of `SELECT b AS a FROM t`. A column
                    // of a view that reads the renamed column takes the new
                    // name, as `a` of `SELECT * FROM v` when v has `t.a`.
                    if takes_renamed_column_name(
                        SourceSchemas::of(self.schema),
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
            view_columns.rename_columns(explicit);
            Ok(view_columns)
        }

        /// Whether `table_name` in the database `table_db` is the target table.
        fn is_target(&self, table_name: &str, table_db: Option<&str>) -> bool {
            crate::schema::ident::same(
                self.schema.ident_rules(),
                table_name,
                &self.target_table_norm,
            ) && self.is_local(table_db)
        }

        /// Whether the database qualifier `db` names this database. No
        /// qualifier does.
        fn is_local(&self, db: Option<&str>) -> bool {
            db.is_none_or(|db| {
                self.local_qualifiers.iter().any(|qualifier| {
                    crate::schema::ident::same(self.schema.ident_rules(), qualifier, db)
                })
            })
        }

        fn rewrite_expr(
            &mut self,
            expr: &mut ast::Expr,
            sources: &[ViewSourceInfo],
            outer_scopes: &[&[ViewSourceInfo]],
            changed: &mut bool,
        ) -> Result<()> {
            let mut outer_scopes_for_subqueries: Vec<&[ViewSourceInfo]> =
                Vec::with_capacity(outer_scopes.len() + 1);
            if !sources.is_empty() {
                outer_scopes_for_subqueries.push(sources);
            }
            outer_scopes_for_subqueries.extend_from_slice(outer_scopes);
            walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
                *changed |= self.rewrite_column_ref(e, sources, outer_scopes);
                if let ast::Expr::Subquery(select)
                | ast::Expr::Exists(select)
                | ast::Expr::InSelect { rhs: select, .. } = e
                {
                    *changed |= self.rewrite_select(select, &outer_scopes_for_subqueries)?;
                }
                Ok(WalkControl::Continue)
            })?;
            Ok(())
        }

        /// Gives a reference to the renamed column its new name. Returns
        /// whether it changed `expr`.
        fn rewrite_column_ref(
            &self,
            expr: &mut ast::Expr,
            sources: &[ViewSourceInfo],
            outer_scopes: &[&[ViewSourceInfo]],
        ) -> bool {
            let source = match &*expr {
                ast::Expr::Qualified(ns, col) if self.is_old_column(col) => {
                    let ns_norm = normalize_ident(self.schema.ident_rules(), ns.as_str());
                    find_source(sources, outer_scopes, |source| {
                        source.names_column(&ns_norm, &self.local_qualifiers, &self.old_column_norm)
                    })
                }
                ast::Expr::DoublyQualified(schema, ns, col) if self.is_old_column(col) => {
                    let schema_norm = normalize_ident(self.schema.ident_rules(), schema.as_str());
                    if !self.local_qualifiers.contains(&schema_norm) {
                        return false;
                    }
                    let ns_norm = normalize_ident(self.schema.ident_rules(), ns.as_str());
                    find_source(sources, outer_scopes, |source| {
                        source.names_column(
                            &ns_norm,
                            std::slice::from_ref(&schema_norm),
                            &self.old_column_norm,
                        )
                    })
                }
                ast::Expr::Id(col) | ast::Expr::Name(col) if self.is_old_column(col) => {
                    let col_norm = normalize_ident(self.schema.ident_rules(), col.as_str());
                    find_source(sources, outer_scopes, |source| {
                        source.columns_before.contains(&col_norm)
                    })
                }
                _ => None,
            };
            let new_name = match source {
                Some(source) if source.is_target_table => self.new_column.to_string(),
                Some(source) => match source.rename_map.get(&self.old_column_norm) {
                    Some(mapped) => mapped.to_string(),
                    None => return false,
                },
                None => return false,
            };
            match expr {
                ast::Expr::Qualified(_, col) | ast::Expr::DoublyQualified(_, _, col) => {
                    *col = ast::Name::exact(new_name);
                }
                _ => *expr = ast::Expr::Id(ast::Name::exact(new_name)),
            }
            true
        }

        fn is_old_column(&self, col: &ast::Name) -> bool {
            crate::schema::ident::same(
                self.schema.ident_rules(),
                col.as_str(),
                &self.old_column_norm,
            )
        }

        fn rewrite_using_columns(
            &self,
            cols: &mut [ast::Name],
            left_sources: &[ViewSourceInfo],
            right: &ViewSourceInfo,
        ) -> bool {
            let old_column_norm = self.old_column_norm.as_str();
            let mut changed = false;
            let left_map = left_sources
                .iter()
                .find_map(|source| source.rename_map.get(old_column_norm));
            let left_has_target = left_sources.iter().any(|source| source.is_target_table);
            let right_map = right.rename_map.get(old_column_norm);
            let should_rename = left_has_target
                || right.is_target_table
                || left_map.is_some()
                || right_map.is_some();
            if !should_rename {
                return false;
            }
            let replacement = left_map
                .or(right_map)
                .map(|s| s.as_str())
                .unwrap_or(self.new_column);

            for col in cols {
                if crate::schema::ident::same(
                    self.schema.ident_rules(),
                    col.as_str(),
                    old_column_norm,
                ) {
                    *col = ast::Name::exact(replacement.to_string());
                    changed = true;
                }
            }
            changed
        }
    }

    /// The source that a column reference names: the one source that
    /// `matches` in `sources`, else in the first of `outer_scopes` that has
    /// one. A scope where more than one source matches makes the reference
    /// ambiguous, and it names none.
    fn find_source<'s>(
        sources: &'s [ViewSourceInfo],
        outer_scopes: &[&'s [ViewSourceInfo]],
        matches: impl Fn(&ViewSourceInfo) -> bool,
    ) -> Option<&'s ViewSourceInfo> {
        for scope in std::iter::once(sources).chain(outer_scopes.iter().copied()) {
            let mut found = scope.iter().filter(|source| matches(source));
            if let Some(first) = found.next() {
                return found.next().is_none().then_some(first);
            }
        }
        None
    }

    /// The names that qualify the columns of a FROM item with the alias
    /// `alias`: the alias, or else `table_name`, the normalized name of the
    /// table that the item reads.
    fn item_qualifiers(
        rules: &dyn IdentRules,
        alias: &Option<ast::As>,
        table_name: Option<String>,
    ) -> Vec<String> {
        let mut qualifiers = alias_qualifiers(rules, alias);
        if qualifiers.is_empty() {
            qualifiers.extend(table_name);
        }
        qualifiers
    }

    fn alias_qualifiers(rules: &dyn IdentRules, alias: &Option<ast::As>) -> Vec<String> {
        alias
            .as_ref()
            .map(|alias| vec![normalize_ident(rules, alias.name().as_str())])
            .unwrap_or_default()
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

    fn build_rename_map(
        rules: &dyn IdentRules,
        before_cols: &[String],
        after_cols: &[String],
        old_column_norm: &str,
    ) -> HashMap<String, String> {
        let mut map = HashMap::default();
        for (before, after) in before_cols.iter().zip(after_cols.iter()) {
            if same(rules, before, old_column_norm) && !same(rules, after, before) {
                map.insert(old_column_norm.to_string(), after.to_string());
            }
        }
        map
    }

    fn build_rename_map_from_columns(
        rules: &dyn IdentRules,
        before_cols: &[Column],
        after_cols: &[Column],
        old_column_norm: &str,
    ) -> HashMap<String, String> {
        if before_cols.len() != after_cols.len() {
            return HashMap::default();
        }
        let mut map = HashMap::default();
        for (before, after) in before_cols.iter().zip(after_cols.iter()) {
            if same(rules, &before.name, old_column_norm) && !same(rules, &after.name, &before.name)
            {
                map.insert(old_column_norm.to_string(), after.name.clone());
            }
        }
        map
    }

    fn table_source_columns(
        schema: &Schema,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Option<Vec<String>> {
        if let Some(table) = schema.get_table(namespace, table_name) {
            return Some(table.columns().iter().map(|col| col.name.clone()).collect());
        }
        if let Some(view) = schema.get_view(namespace, table_name) {
            return Some(view.columns.iter().map(|col| col.name.clone()).collect());
        }
        None
    }
}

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

/// Rewrite table name references inside a trigger's body commands for ALTER TABLE RENAME.
/// Updates tbl_name fields in INSERT/UPDATE/DELETE commands and table references
/// in FROM clauses and qualified expressions throughout the trigger body.
pub(crate) fn rewrite_trigger_cmd_table_refs(
    rules: &dyn IdentRules,
    cmd: &mut ast::TriggerCmd,
    old_tbl: &str,
    new_tbl: &str,
) {
    rewrite_trigger_cmd_in_scope(cmd, TableRenameScope::new(rules, old_tbl, new_tbl));
}

/// Renames the table `old_tbl` to `new_tbl` in the WHEN clause and the
/// commands of a trigger. In a database with namespaces, `table_qualifiers`
/// are the names of the table's namespace, and `unqualified_names_table`
/// says whether the trigger is in that namespace. A name without a
/// qualifier is the table only then, and a qualified name is the table only
/// when its qualifier is one of `table_qualifiers`. Without namespaces,
/// `table_qualifiers` is None, and each name of the table is renamed.
pub(crate) fn rewrite_trigger_table_refs(
    rules: &dyn IdentRules,
    when_clause: Option<&mut ast::Expr>,
    commands: &mut [ast::TriggerCmd],
    old_tbl: &str,
    new_tbl: &str,
    unqualified_names_table: bool,
    table_qualifiers: Option<&[String]>,
) {
    let scope = match table_qualifiers {
        Some(_) => TableRenameScope {
            unqualified_names_table,
            table_qualifiers,
            ..TableRenameScope::new(rules, old_tbl, new_tbl)
        },
        None => TableRenameScope::new(rules, old_tbl, new_tbl),
    };
    if let Some(when) = when_clause {
        rewrite_expr_table_refs(when, scope);
    }
    for cmd in commands {
        rewrite_trigger_cmd_in_scope(cmd, scope);
    }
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

/// Collect the names by which each result column of a single SELECT arm can be
/// referenced from ORDER BY. Mirrors the set of identifiers SQLite would
/// consider when resolving a bare ORDER BY identifier against that arm's
/// output column list.
pub(crate) fn output_column_aliases(
    rules: &dyn IdentRules,
    one_select: &ast::OneSelect,
) -> Vec<String> {
    let ast::OneSelect::Select { columns, .. } = one_select else {
        return Vec::new();
    };
    columns
        .iter()
        .filter_map(|col| match col {
            ast::ResultColumn::Expr(_, Some(alias)) => {
                Some(normalize_ident(rules, alias.name().as_str()))
            }
            ast::ResultColumn::Expr(expr, None) => match expr.as_ref() {
                ast::Expr::Id(name) | ast::Expr::Name(name) => {
                    Some(normalize_ident(rules, name.as_str()))
                }
                ast::Expr::Qualified(_, col) | ast::Expr::DoublyQualified(_, _, col) => {
                    Some(normalize_ident(rules, col.as_str()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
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

/// The FROM items of one SELECT, with the column names from before the
/// rename, as [resolve_order_by_term] sees them. Names are normalized.
pub(crate) trait OrderByScope {
    /// The number of FROM items.
    fn source_count(&self) -> usize;
    /// Whether the FROM item at `source` has a column named `column`.
    fn has_column(&self, source: usize, column: &str) -> bool;
    /// Whether `qualifier` names the FROM item at `source`, when the
    /// database qualifier `database` is written before it or None is.
    fn is_named(&self, source: usize, database: Option<&str>, qualifier: &str) -> bool;
    /// Whether the column of the FROM item at `source` that has the name of
    /// the renamed column takes the new name. That is so for the renamed
    /// column itself, and for a column of a view or subquery that reads it.
    fn renames_column(&self, source: usize) -> bool;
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
    scopes: &[Option<impl OrderByScope>],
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
    scopes: &[Option<impl OrderByScope>],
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
            (0..scope.source_count()).any(|source| {
                qualifier
                    .as_deref()
                    .is_none_or(|qualifier| scope.is_named(source, None, qualifier))
                    && scope.has_column(source, name)
                    && !scope.renames_column(source)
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

/// Renames the table `normalized_from` to `to` in a view. In a database
/// with namespaces, `unqualified_names_table` says whether the view is in
/// the table's namespace, and `table_qualifiers` are the names of that
/// namespace; without namespaces both are ignored.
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
    match table_qualifiers {
        Some(qualifiers) => rewrite_select_namespace_table_refs(
            rules,
            &mut select,
            normalized_from,
            to,
            unqualified_names_table,
            qualifiers,
        ),
        None => rewrite_select_table_refs(rules, &mut select, normalized_from, to),
    }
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

/// The qualifiers that name `namespace` in the body of a view, or None when
/// the database has no namespaces and any qualifier may name a table.
pub(crate) fn table_qualifiers(schema: &Schema, namespace: NamespaceId) -> Option<Vec<String>> {
    if !schema.supports_namespaces() {
        return None;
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
    scope: &impl OrderByScope,
    term: &ast::Expr,
) -> Option<OrderByTerm> {
    if let ast::Expr::Id(name) | ast::Expr::Name(name) = term {
        let name = normalize_ident(rules, name.as_str());
        // A `*` has a column of each column of the FROM items that it reads.
        let star_column = |qualifier: Option<&ast::Name>| {
            let qualifier = qualifier.map(|qualifier| normalize_ident(rules, qualifier.as_str()));
            (0..scope.source_count())
                .find(|&source| {
                    qualifier
                        .as_deref()
                        .is_none_or(|qualifier| scope.is_named(source, None, qualifier))
                        && scope.has_column(source, &name)
                })
                .map(|source| {
                    if scope.renames_column(source) {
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
                    scope.is_named(*source, None, &normalize_ident(rules, qualifier.as_str()))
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
    scope: &impl OrderByScope,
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

/// The FROM item of `scope` that the column reference `expr` names, by its
/// index, and the normalized name of the column. None when `expr` is not a
/// column reference, or when no FROM item has the column, or more than one.
fn order_by_column_source(
    rules: &dyn IdentRules,
    scope: &impl OrderByScope,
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
    let mut sources = (0..scope.source_count()).filter(|&source| {
        scope.has_column(source, &column)
            && qualifier
                .as_deref()
                .is_none_or(|qualifier| scope.is_named(source, database.as_deref(), qualifier))
    });
    let source = sources.next()?;
    sources.next().is_none().then_some((source, column))
}

/// The SELECTs of the compound `body`, in order.
pub(crate) fn one_selects(body: &ast::SelectBody) -> impl Iterator<Item = &ast::OneSelect> {
    std::iter::once(&body.select).chain(body.compounds.iter().map(|compound| &compound.select))
}

/// The SELECTs of the compound `body`, in order, to change them.
fn one_selects_mut(body: &mut ast::SelectBody) -> impl Iterator<Item = &mut ast::OneSelect> {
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

pub fn rewrite_select_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    old_tbl: &str,
    new_tbl: &str,
) {
    rewrite_select_in_scope(select, TableRenameScope::new(rules, old_tbl, new_tbl));
}

/// Renames the table `old_tbl` of a namespace to `new_tbl` in `select`, the
/// body of a view. A name written without a qualifier is the table only when
/// `unqualified_names_table`, that is, when the view is in the table's
/// namespace; a qualified name is the table only when its qualifier is one
/// of `table_qualifiers`, the names of the table's namespace.
pub(crate) fn rewrite_select_namespace_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    old_tbl: &str,
    new_tbl: &str,
    unqualified_names_table: bool,
    table_qualifiers: &[String],
) {
    rewrite_select_in_scope(
        select,
        TableRenameScope {
            unqualified_names_table,
            table_qualifiers: Some(table_qualifiers),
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
    /// The qualifiers that name the table's namespace; None takes any.
    table_qualifiers: Option<&'a [String]>,
    /// When set, a reference to the table keeps its name and gets this
    /// qualifier, and column qualifiers and table functions are left alone.
    new_qualifier: Option<&'a str>,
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
            table_qualifiers: None,
            new_qualifier: None,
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
        match one {
            ast::OneSelect::Select {
                from: Some(from), ..
            } => self.inside_from_clause(from),
            _ => self,
        }
    }

    fn inside_from_clause(self, from: &ast::FromClause) -> Self {
        match self.qualifier_target_in_from_clause(from) {
            Some(qualifier_is_table) => Self {
                qualifier_is_table,
                ..self
            },
            None => self,
        }
    }

    /// The scope inside a trigger command that changes `target`. A column
    /// qualifier with the old name names `target`, which has no qualifier,
    /// so it is the table only when a name without a qualifier is.
    fn inside_command_target(self, target: &ast::Name) -> Self {
        if self.is_old_name(target) {
            Self {
                qualifier_is_table: self.unqualified_names_table,
                ..self
            }
        } else {
            self
        }
    }

    /// Renames `target`, the table that a trigger command changes, when it
    /// is the table. It has no qualifier.
    fn rename_command_target(&self, target: &mut ast::Name) {
        if self.unqualified_names_table && self.is_old_name(target) {
            *target = self.new_name();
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
    /// the renamed table, as SQLite does. A scope without a list of
    /// qualifiers takes any schema name: SQLite binds a CHECK or an index
    /// WHERE to its own table whatever the schema name is.
    fn rename_column_table(&self, schema: Option<&ast::Name>, tbl: &mut ast::Name) {
        if self.renames_qualifier(tbl)
            && schema.is_none_or(|schema| self.qualifier_names_table_namespace(schema))
        {
            *tbl = self.new_name();
        }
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
                ast::Expr::Qualified(tbl, _) => scope.rename_column_table(None, tbl),
                ast::Expr::DoublyQualified(schema, tbl, _) => {
                    scope.rename_column_table(Some(schema), tbl)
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
        if let Some(ref mut wc) = index.where_clause {
            rewrite_expr_table_refs(wc, scope);
        }
    }
    if let ast::UpsertDo::Set {
        ref mut sets,
        ref mut where_clause,
    } = upsert.do_clause
    {
        for set in sets {
            rewrite_expr_table_refs(&mut set.expr, scope);
        }
        if let Some(ref mut wc) = where_clause {
            rewrite_expr_table_refs(wc, scope);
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
