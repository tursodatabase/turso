use crate::alloc::TursoIteratorExt;
use crate::ast;
use crate::namespace::NamespaceId;
use crate::schema::ident::{same, IdentRules, SqliteIdentRules};
use crate::schema::ColDef;
use crate::translate::expand::{
    from_group, star_column_uses_merged_value, unwrap_leading_from_groups, FromGroup,
};
use crate::translate::expr::{skip_parens_and_collate, unwrap_parens, WalkControl};
use crate::translate::plan::{
    left_using_column_sources, unqualified_column_sources, ColumnLookup, JoinInfo, JoinType,
};
use crate::translate::planner::ROWID_STRS;
use crate::util::{
    extract_column_name_from_expr, normalize_ident, type_from_name, visit_select, AstVisitor,
};
use crate::vdbe::affinity::Affinity;
use crate::{
    schema::{BTreeTable, Column, Schema, Table, View},
    sync::Arc,
    LimboError, Result,
};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::cell::RefCell;

/// Information about a table referenced in a view
#[derive(Debug, Clone)]
pub struct ViewTable {
    /// Unqualified table name, normalized.
    pub name: String,
    /// Database qualifier if present, normalized.
    pub db_name: Option<String>,
    /// Optional alias (e.g., "c" in "FROM customers c")
    pub alias: Option<String>,
}

/// Information about a column in the view's output
#[derive(Debug, Clone)]
pub struct ViewColumn {
    /// Index into ViewColumnSchema.tables indicating which table this column comes from
    /// For computed columns or constants, this will be usize::MAX
    pub table_index: usize,
    /// The actual column definition
    pub column: Column,
    /// Whether the column has the name of the column that it reads, so that
    /// RENAME COLUMN of that column renames it too. An alias or a column
    /// list gives the column its own name, as `x` in `SELECT a AS x FROM t`,
    /// also when that name is the same, as in `SELECT a AS a FROM t`.
    named_by_source: bool,
}

impl ViewColumn {
    /// The column of a `*` that finds no column, as when the tables that the
    /// view reads are missing.
    pub(super) fn unresolved_star() -> Self {
        ViewColumn {
            table_index: usize::MAX,
            column: Column::new_default_text("*".to_string(), "TEXT".to_string(), None),
            named_by_source: false,
        }
    }
}

/// Schema information for a view, tracking which columns come from which tables
#[derive(Debug, Clone)]
pub struct ViewColumnSchema {
    /// All tables referenced by the view (in order of appearance)
    pub tables: Vec<ViewTable>,
    /// The view's output columns with their table associations
    pub columns: Vec<ViewColumn>,
}

impl ViewColumnSchema {
    /// Get all columns as a flat vector (without table association info)
    #[turso_macros::allocation_site(crate::alloc::SchemaAllocationSite::FlatViewColumns)]
    pub fn flat_columns(&self) -> Result<crate::alloc::Vec<Column>> {
        Ok(self
            .columns
            .iter()
            .map(|vc| vc.column.clone())
            .try_collect()?)
    }

    /// Get columns that belong to a specific table
    pub fn table_columns(&self, table_index: usize) -> Vec<Column> {
        self.columns
            .iter()
            .filter(|vc| vc.table_index == table_index)
            .map(|vc| vc.column.clone())
            .collect()
    }

    /// Makes the names of the columns unique, as a FROM subquery makes them
    /// unique.
    pub(super) fn make_names_unique(&mut self, rules: &dyn IdentRules) {
        crate::translate::plan::make_column_names_unique(
            rules,
            self.columns
                .iter_mut()
                .map(|column| &mut column.column.name),
        );
    }

    /// Name the view's columns from the column list of `CREATE VIEW v(x, y)`,
    /// or of a CTE `c(x, y)`. As in SQLite, the view then has the columns of
    /// the list. When the body has another number of columns, as after a
    /// table that it reads is made again with other columns, the columns of
    /// the list have no type, as in SQLite's sqlite3ViewGetColumnNames.
    pub(crate) fn rename_columns(&mut self, names: &[ast::IndexedColumn]) {
        if !names.is_empty() && names.len() != self.columns.len() {
            let (ty, _) = type_from_name("");
            self.columns = names
                .iter()
                .map(|name| ViewColumn {
                    table_index: usize::MAX,
                    column: Column::new(
                        name.col_name.as_str().to_string(),
                        String::new(),
                        None,
                        None,
                        ty,
                        None,
                        ColDef::default(),
                    ),
                    named_by_source: false,
                })
                .collect();
            return;
        }
        for (view_column, name) in self.columns.iter_mut().zip(names) {
            // as_str: Display would render the quoted form, embedding literal
            // quote characters in the name
            view_column.column.name = name.col_name.as_str().to_string();
            view_column.named_by_source = false;
        }
    }
}

#[derive(Clone)]
struct ViewSource {
    qualifiers: Vec<String>,
    columns: Vec<ViewColumn>,
    /// The column that a name of the rowid reads in this source, for a table
    /// that has a rowid: its INTEGER PRIMARY KEY, or a column `rowid`. None
    /// for a source without a rowid, such as a view or a subquery.
    rowid: Option<ViewColumn>,
    /// The join that added this source. The first source has no join.
    join_info: Option<JoinInfo>,
    rules: &'static dyn IdentRules,
}

/// The schemas where a SELECT finds the tables and views that it reads.
#[derive(Clone, Copy)]
pub(crate) struct SourceSchemas<'a> {
    /// The schema of the database of the SELECT.
    schema: &'a Schema,
    /// The other databases, for a SELECT of a TEMP view or trigger. As in
    /// SQLite, such a SELECT finds a table or view without a database name
    /// in temp, else in main, else in the first attached database that has
    /// it, and one named `main.t` or `aux.t` in that database.
    others: Option<OtherDatabases<'a>>,
    /// The table of an ALTER TABLE, with its columns after the change, see
    /// [SourceSchemas::with_altered_table].
    altered: Option<AlteredTable<'a>>,
}

/// A table of an ALTER TABLE that the view column code reads with its
/// columns after the change, while the schema still has the table before it.
#[derive(Clone, Copy)]
struct AlteredTable<'a> {
    /// The table in its schema.
    table: &'a BTreeTable,
    /// The columns of the table after the change.
    columns: &'a [Column],
    /// The columns of the views that the code reads from their bodies.
    views: &'a ViewBodyColumns,
}

/// The databases other than temp that a SELECT of a TEMP view or trigger
/// reads, see [SourceSchemas::others].
#[derive(Clone, Copy)]
struct OtherDatabases<'a> {
    main: &'a Schema,
    /// The attached databases, each with its normalized name, in the order
    /// in which a name without a database name is searched.
    attached: &'a [(String, Arc<Schema>)],
    /// The columns of the views of temp that the view column code read from
    /// their bodies, see [SourceSchemas::view_body_columns].
    temp_views: &'a ViewBodyColumns,
}

impl<'a> OtherDatabases<'a> {
    /// Main, then the attached databases, each with its normalized name.
    fn in_search_order(self) -> impl Iterator<Item = (&'a str, &'a Schema)> {
        std::iter::once(("main", self.main)).chain(
            self.attached
                .iter()
                .map(|(name, schema)| (name.as_str(), schema.as_ref())),
        )
    }
}

/// The columns of the views that the view column code reads from their
/// bodies: the views of temp for the SELECTs of TEMP views and triggers, and
/// all views for the columns after an ALTER TABLE. The code reads each view
/// one time, also when a view reads another view many times.
#[derive(Default)]
pub(crate) struct ViewBodyColumns {
    views: RefCell<ColumnsOfViews>,
}

/// The columns of each view, by the address of the view. None while the
/// code reads the view, so that a view that is defined through itself stops
/// there, and for a view whose columns the code cannot find.
type ColumnsOfViews = HashMap<*const View, Option<crate::alloc::Vec<Column>>>;

impl<'a> SourceSchemas<'a> {
    /// The schemas of a SELECT that reads only its own database.
    pub(crate) fn of(schema: &'a Schema) -> Self {
        Self {
            schema,
            others: None,
            altered: None,
        }
    }

    /// The schemas of a SELECT of a TEMP view or trigger. `attached` has the
    /// attached databases, each with its normalized name, in the order in
    /// which a name without a database name is searched. `temp_views` keeps
    /// the columns of the views of temp that such a SELECT reads.
    pub(crate) fn of_temp(
        temp: &'a Schema,
        main: &'a Schema,
        attached: &'a [(String, Arc<Schema>)],
        temp_views: &'a ViewBodyColumns,
    ) -> Self {
        Self {
            schema: temp,
            others: Some(OtherDatabases {
                main,
                attached,
                temp_views,
            }),
            altered: None,
        }
    }

    /// These schemas, where the view column code reads `table`, a table of
    /// the schemas, with `columns`, its columns after an ALTER TABLE. The
    /// code then reads each view from its body, so that a view that reads
    /// the table through other views also gets these columns. `views` keeps
    /// the columns of the views. The code finds `table` by its address, so
    /// it must be the object that the schema holds: a copy of it matches no
    /// table, and each view keeps the columns from before the change.
    pub(crate) fn with_altered_table(
        self,
        table: &'a BTreeTable,
        columns: &'a [Column],
        views: &'a ViewBodyColumns,
    ) -> Self {
        Self {
            altered: Some(AlteredTable {
                table,
                columns,
                views,
            }),
            ..self
        }
    }

    /// The columns after the ALTER TABLE of these schemas, when `table` is
    /// its table.
    fn altered_columns(&self, table: Option<&Table>) -> Option<&'a [Column]> {
        let altered = self.altered?;
        let table = table?.btree()?;
        std::ptr::eq(Arc::as_ptr(&table), altered.table).then_some(altered.columns)
    }

    /// The columns of `view`, a view in `namespace`, that a SELECT with these
    /// schemas reads, from the body of the view: the body finds its tables
    /// and views in these schemas. [View::columns] of a view of temp has
    /// only the columns that temp gave when the view was built, so a TEMP
    /// view that reads a table of another database has none of them there,
    /// and no view has there the columns after an ALTER TABLE. None for
    /// schemas that read neither the other databases of temp nor a table of
    /// an ALTER TABLE, for a view whose body is being read, as in a view that
    /// is defined through itself, and for a view whose columns cannot be
    /// found.
    fn view_body_columns(
        &self,
        namespace: NamespaceId,
        view: &View,
    ) -> Option<crate::alloc::Vec<Column>> {
        let body_columns = match (self.altered, self.others) {
            (Some(altered), _) => altered.views,
            (None, Some(others)) => others.temp_views,
            (None, None) => return None,
        };
        let key = std::ptr::from_ref(view);
        let read = body_columns.views.borrow().get(&key).cloned();
        if let Some(columns) = read {
            return columns;
        }
        body_columns.views.borrow_mut().insert(key, None);
        let columns = columns_of_view(namespace, view, *self).ok();
        body_columns.views.borrow_mut().insert(key, columns.clone());
        columns
    }

    pub(super) fn ident_rules(&self) -> &'static dyn IdentRules {
        self.schema.ident_rules()
    }

    /// The schema of the database of the SELECT.
    pub(crate) fn schema(&self) -> &'a Schema {
        self.schema
    }

    /// Whether these are the schemas of a SELECT of a TEMP view or trigger,
    /// which reads the other databases too.
    pub(super) fn is_of_temp(&self) -> bool {
        self.others.is_some()
    }

    /// Where the table or view `qualifier.name` of a SELECT in `namespace`
    /// is, with `qualifier` None when no database name is written. A table
    /// or view of another database reads only that database.
    pub(super) fn locate(
        &self,
        namespace: NamespaceId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Location<'a> {
        if let Some(others) = self.others {
            let rules = self.ident_rules();
            let has = |schema: &Schema, namespace| {
                schema.get_table(namespace, name).is_some()
                    || schema.get_view(namespace, name).is_some()
            };
            let other = match qualifier {
                Some(qualifier) => others
                    .in_search_order()
                    .find(|(database, _)| same(rules, qualifier, database)),
                None if has(self.schema, namespace) => None,
                None => others
                    .in_search_order()
                    .find(|(_, schema)| has(schema, NamespaceId::ROOT)),
            };
            if let Some((database, schema)) = other {
                return Location {
                    schemas: Self {
                        altered: self.altered,
                        ..Self::of(schema)
                    },
                    namespace: NamespaceId::ROOT,
                    other_database: Some(database),
                };
            }
        }
        Location {
            schemas: *self,
            namespace: view_source_namespace(self.schema, namespace, qualifier),
            other_database: None,
        }
    }
}

/// Where a SELECT finds a table or view, see [SourceSchemas::locate].
pub(super) struct Location<'a> {
    /// The schemas where the body of a view there finds its tables and views.
    pub(super) schemas: SourceSchemas<'a>,
    /// The namespace of the table or view.
    pub(super) namespace: NamespaceId,
    /// The normalized name of the database of the table or view, when it is
    /// not the database of the SELECT: main or an attached database, for a
    /// SELECT of a TEMP view or trigger.
    pub(super) other_database: Option<&'a str>,
}

fn append_view_column_schema(
    schema: ViewColumnSchema,
    tables: &mut Vec<ViewTable>,
) -> Vec<ViewColumn> {
    let table_offset = tables.len();
    tables.extend(schema.tables);
    schema
        .columns
        .into_iter()
        .map(|mut column| {
            if column.table_index != usize::MAX {
                column.table_index += table_offset;
            }
            column
        })
        .collect()
}

fn view_source_from_select_table(
    namespace: NamespaceId,
    select_table: &ast::SelectTable,
    schemas: SourceSchemas,
    ctes: &HashMap<String, ViewColumnSchema>,
    tables: &mut Vec<ViewTable>,
) -> Result<ViewSource> {
    let rules = schemas.ident_rules();
    match select_table {
        ast::SelectTable::Table(name, alias, _) => {
            let table_name = normalize_ident(rules, name.name.as_str());
            let table_alias = alias
                .as_ref()
                .map(|a| normalize_ident(rules, a.name().as_str()));
            let qualifiers = table_alias
                .clone()
                .map_or_else(|| vec![table_name.clone()], |alias| vec![alias]);

            if name.namespace.is_none() {
                if let Some(cte) = ctes.get(&table_name) {
                    return Ok(ViewSource {
                        rules,
                        qualifiers,
                        columns: append_view_column_schema(cte.clone(), tables),
                        rowid: None,
                        join_info: None,
                    });
                }
            }

            let table_index = tables.len();
            tables.push(ViewTable {
                name: table_name.clone(),
                db_name: name
                    .namespace
                    .as_ref()
                    .map(|db| normalize_ident(rules, db.as_str())),
                alias: table_alias,
            });
            let Location {
                schemas: table_schemas,
                namespace: table_namespace,
                ..
            } = schemas.locate(
                namespace,
                name.namespace.as_ref().map(|q| q.as_str()),
                &table_name,
            );
            let schema = table_schemas.schema;
            let mut table = schema.get_table(table_namespace, &table_name);
            let mut view = table
                .is_none()
                .then(|| schema.get_view(table_namespace, &table_name))
                .flatten();
            // The engine's virtual tables are found from every namespace,
            // as the resolver finds them.
            if table.is_none() && view.is_none() && name.namespace.is_none() {
                if let Some(root_table) = schema
                    .get_table(NamespaceId::ROOT, &table_name)
                    .filter(|root_table| matches!(root_table.as_ref(), Table::Virtual(_)))
                {
                    table = Some(root_table);
                    view = None;
                }
            }
            let body_columns = view
                .as_ref()
                .and_then(|view| table_schemas.view_body_columns(table_namespace, view));
            let altered_columns = table_schemas.altered_columns(table.as_deref());
            let source_columns: &[Column] = match (altered_columns, &table, &view, &body_columns) {
                (Some(columns), ..) => columns,
                (None, Some(table), _, _) => table.columns(),
                (None, None, Some(_), Some(columns)) => columns,
                (None, None, Some(view), None) => &view.columns,
                (None, None, None, _) => &[],
            };
            let columns = source_columns
                .iter()
                .cloned()
                .map(|column| ViewColumn {
                    table_index,
                    column,
                    named_by_source: true,
                })
                .collect();
            // As sqlite3ColumnsFromExprList names it, a name of the rowid
            // reads the INTEGER PRIMARY KEY of the table, else a column
            // `rowid` of type INTEGER.
            let rowid = table
                .as_deref()
                .and_then(Table::btree)
                .filter(|btree| btree.has_rowid)
                .map(
                    |_| match source_columns.iter().find(|c| c.is_rowid_alias()) {
                        Some(column) => ViewColumn {
                            table_index,
                            column: column.clone(),
                            named_by_source: true,
                        },
                        None => ViewColumn {
                            table_index,
                            column: Column::new_default_integer(
                                ROWID_STRS[0].to_string(),
                                "INTEGER".to_string(),
                                None,
                            ),
                            named_by_source: false,
                        },
                    },
                );
            Ok(ViewSource {
                rules,
                qualifiers,
                columns,
                rowid,
                join_info: None,
            })
        }
        ast::SelectTable::Select { select, alias, .. } => {
            let derived = extract_view_columns_inner(namespace, select, schemas, ctes)?;
            Ok(ViewSource {
                rules,
                qualifiers: alias
                    .as_ref()
                    .map(|a| vec![normalize_ident(rules, a.name().as_str())])
                    .unwrap_or_default(),
                columns: append_view_column_schema(derived, tables),
                rowid: None,
                join_info: None,
            })
        }
        ast::SelectTable::Sub(from, alias) if from.joins.is_empty() => {
            let mut source_table = from.select.as_ref().clone();
            match &mut source_table {
                ast::SelectTable::Table(_, source_alias, _)
                | ast::SelectTable::TableCall(_, _, source_alias, ..)
                | ast::SelectTable::Select {
                    alias: source_alias,
                    ..
                }
                | ast::SelectTable::Sub(_, source_alias) => source_alias.clone_from(alias),
            }
            view_source_from_select_table(namespace, &source_table, schemas, ctes, tables)
        }
        ast::SelectTable::Sub(from, alias) => {
            let sources = view_sources_from_clause(namespace, from, schemas, ctes, tables)?;
            Ok(ViewSource {
                rules,
                qualifiers: alias
                    .as_ref()
                    .map(|a| vec![normalize_ident(rules, a.name().as_str())])
                    .unwrap_or_default(),
                columns: expand_view_star(&sources),
                rowid: None,
                join_info: None,
            })
        }
        ast::SelectTable::TableCall(name, _, alias, _) => {
            let table_name = normalize_ident(rules, name.name.as_str());
            let table_alias = alias
                .as_ref()
                .map(|a| normalize_ident(rules, a.name().as_str()));
            let qualifiers = table_alias
                .clone()
                .map_or_else(|| vec![table_name.clone()], |alias| vec![alias]);
            let table_index = tables.len();
            tables.push(ViewTable {
                name: table_name.clone(),
                db_name: name
                    .namespace
                    .as_ref()
                    .map(|db| normalize_ident(rules, db.as_str())),
                alias: table_alias,
            });
            let columns = schemas
                .schema
                .get_table(namespace, &table_name)
                .map(|table| {
                    table
                        .columns()
                        .iter()
                        .cloned()
                        .map(|column| ViewColumn {
                            table_index,
                            column,
                            named_by_source: true,
                        })
                        .collect()
                })
                .unwrap_or_default();
            Ok(ViewSource {
                rules,
                qualifiers,
                columns,
                rowid: None,
                join_info: None,
            })
        }
    }
}

/// The namespace a FROM item of a view body is looked up in: `qualifier`,
/// the one it is written with, else the view's own. A namespace is named by
/// its name. Any other qualifier names a database, and since a view only
/// reads its own database, that is the root namespace of this schema.
fn view_source_namespace(
    schema: &Schema,
    view_namespace: NamespaceId,
    qualifier: Option<&str>,
) -> NamespaceId {
    let Some(qualifier) = qualifier else {
        return view_namespace;
    };
    schema
        .namespace_named(&normalize_ident(schema.ident_rules(), qualifier))
        .unwrap_or(NamespaceId::ROOT)
}

fn view_output_column(source: &ViewColumn) -> ViewColumn {
    ViewColumn {
        table_index: source.table_index,
        named_by_source: source.named_by_source,
        column: Column::new(
            source.column.name.clone(),
            source.column.ty_str.clone(),
            None,
            None,
            source.column.ty(),
            source.column.text_collation(),
            ColDef::default(),
        ),
    }
}

/// Collect view sources and validate their NATURAL and USING clauses.
///
/// Stored view metadata must use the same join-column rules as normal name binding.
fn view_sources_from_clause(
    namespace: NamespaceId,
    from: &ast::FromClause,
    schemas: SourceSchemas,
    ctes: &HashMap<String, ViewColumnSchema>,
    tables: &mut Vec<ViewTable>,
) -> Result<Vec<ViewSource>> {
    // A group in parentheses without an alias that starts the list is a part
    // of the list, as the planner reads it. So in `FROM (t JOIN u)`, `t.a`
    // reads the column of `t`.
    if from_group(&from.select, true) == Some(FromGroup::PartOfList) {
        let from = unwrap_leading_from_groups(from.clone());
        return view_sources_from_clause(namespace, &from, schemas, ctes, tables);
    }
    let rules = schemas.ident_rules();
    let first = view_source_from_select_table(namespace, &from.select, schemas, ctes, tables)?;
    let mut sources = vec![first];
    // SQLite enables strict USING checks for the full list when any join keeps right rows.
    let has_right_or_full_join = from
        .joins
        .iter()
        .any(|join| JoinType::from_join_operator(&join.operator).keeps_right_rows());

    for join in &from.joins {
        let right = view_source_from_select_table(namespace, &join.table, schemas, ctes, tables)?;
        let natural = matches!(
            join.operator,
            ast::JoinOperator::TypedJoin(Some(join_type))
                if join_type.contains(ast::JoinType::NATURAL)
        );
        let merged = if natural {
            if join.constraint.is_some() {
                return Err(LimboError::ParseError(
                    "a NATURAL join may not have an ON or USING clause".to_string(),
                ));
            }
            let mut merged = Vec::new();
            for right_name in right
                .columns
                .iter()
                .filter(|column| !column.column.hidden())
                .map(|column| column.column.name.as_str())
            {
                if has_left_view_using_column(&sources, right_name, true, has_right_or_full_join)? {
                    merged.push(normalize_ident(rules, right_name));
                }
            }
            merged
        } else if let Some(ast::JoinConstraint::Using(names)) = &join.constraint {
            let mut merged = Vec::with_capacity(names.len());
            for name in names {
                let normalized = normalize_ident(rules, name.as_str());
                // SQLite checks the new right source first. This order controls the error text.
                let in_right = right.columns.iter().any(|column| {
                    crate::schema::ident::same(rules, &column.column.name, &normalized)
                });
                if !in_right
                    || !has_left_view_using_column(
                        &sources,
                        name.as_str(),
                        false,
                        has_right_or_full_join,
                    )?
                {
                    return Err(LimboError::UndefinedColumn(format!(
                        "cannot join using column {} - column not present in both tables",
                        name.as_str()
                    )));
                }
                merged.push(normalized);
            }
            merged
        } else {
            Vec::new()
        };

        sources.push(ViewSource {
            rules,
            join_info: Some(JoinInfo {
                join_type: JoinType::from_join_operator(&join.operator),
                using: merged.into_iter().map(ast::Name::exact).collect(),
                no_reorder: matches!(
                    join.operator,
                    ast::JoinOperator::TypedJoin(Some(join_type))
                        if join_type.contains(ast::JoinType::CROSS)
                ),
                lateral: false,
            }),
            ..right
        });
    }
    Ok(sources)
}

/// Return true if a source on the left side of a join has this USING column.
/// The rules are the planner's; see [left_using_column_sources].
fn has_left_view_using_column(
    sources: &[ViewSource],
    column_name: &str,
    ignore_hidden_columns: bool,
    has_right_or_full_join: bool,
) -> Result<bool> {
    let found = left_using_column_sources(
        rules_of_sources(sources),
        sources,
        column_name,
        has_right_or_full_join,
        |source| source.join_info.as_ref(),
        |source| {
            // NATURAL ignores hidden columns, but an explicit USING clause can name one.
            source.columns.iter().position(|column| {
                (!ignore_hidden_columns || !column.column.hidden())
                    && same(source.rules, &column.column.name, column_name)
            })
        },
    )?;
    Ok(!found.is_empty())
}

/// Expand a view's bare star with SQLite's visible join-column shape.
///
/// USING hides the right copy. A later RIGHT or FULL JOIN can change the
/// metadata source of the one visible copy.
fn expand_view_star(sources: &[ViewSource]) -> Vec<ViewColumn> {
    let mut columns = Vec::new();
    for (source_index, source) in sources.iter().enumerate() {
        for source_column in source
            .columns
            .iter()
            .filter(|column| !column.column.hidden())
        {
            let is_right_using_copy = source.join_info.as_ref().is_some_and(|join_info| {
                join_info.merges_column(source.rules, &source_column.column.name)
            });
            if !is_right_using_copy {
                columns.push(view_star_column(sources, source_index, source_column));
            }
        }
    }
    columns
}

/// Return the metadata source for one `*` or `table.*` column.
///
/// SQLite binds this column as an unqualified name when a later USING clause
/// merges it and a later RIGHT or FULL JOIN exists.
fn view_star_column(
    sources: &[ViewSource],
    source_index: usize,
    source_column: &ViewColumn,
) -> ViewColumn {
    let column_name = source_column.column.name.as_str();
    if star_column_uses_merged_value(
        sources[source_index].rules,
        sources[source_index + 1..]
            .iter()
            .filter_map(|source| source.join_info.as_ref()),
        column_name,
    ) {
        return resolve_view_column(sources, column_name)
            .expect("source_column itself has this name");
    }
    view_output_column(source_column)
}

/// Resolve metadata for an unqualified view column with the same rules as
/// query binding; see [unqualified_column_sources]. A merged FULL JOIN USING
/// column takes its declared type and collation from its first source.
///
/// SQLite accepts a view whose column name is ambiguous, so this uses the
/// first copy instead of failing.
fn resolve_view_column(sources: &[ViewSource], column_name: &str) -> Option<ViewColumn> {
    let found = unqualified_column_sources(
        rules_of_sources(sources),
        sources,
        column_name,
        |source| source.join_info.as_ref(),
        |source| match source
            .columns
            .iter()
            .position(|column| same(source.rules, &column.column.name, column_name))
        {
            Some(column_index) => ColumnLookup::Found(column_index),
            None => ColumnLookup::Missing,
        },
    );
    let &(source_index, column_index) = found.sources.first()?;
    let first_column = &sources[source_index].columns[column_index];
    if found.sources.len() == 1 {
        return Some(view_output_column(first_column));
    }
    Some(view_merged_column(first_column))
}

/// Metadata for a FULL JOIN USING column that more than one source supplies.
///
/// The column is a merged value, not a plain column, so SQLite 3.50 reports
/// no declared type for it. It still takes the first source's affinity.
/// (SQLite 3.53 instead names the type after that affinity, such as INT.)
fn view_merged_column(first_column: &ViewColumn) -> ViewColumn {
    ViewColumn {
        table_index: first_column.table_index,
        named_by_source: first_column.named_by_source,
        column: Column::new(
            first_column.column.name.clone(),
            String::new(),
            None,
            None,
            first_column.column.affinity().to_type(),
            first_column.column.text_collation(),
            ColDef::default(),
        ),
    }
}

fn extract_view_columns_inner(
    namespace: NamespaceId,
    select_stmt: &ast::Select,
    schemas: SourceSchemas,
    outer_ctes: &HashMap<String, ViewColumnSchema>,
) -> Result<ViewColumnSchema> {
    let mut view_columns =
        extract_view_columns_with_source_names(namespace, select_stmt, schemas, outer_ctes)?;
    view_columns.make_names_unique(schemas.ident_rules());
    Ok(view_columns)
}

/// [extract_view_columns_inner] before it makes the names of the columns
/// unique. So two columns can have the same name, as the columns `a` of
/// `SELECT * FROM (SELECT b AS a FROM t) x, t`. RENAME COLUMN finds the
/// columns that take the new name by these names.
pub(super) fn extract_view_columns_with_source_names(
    namespace: NamespaceId,
    select_stmt: &ast::Select,
    schemas: SourceSchemas,
    outer_ctes: &HashMap<String, ViewColumnSchema>,
) -> Result<ViewColumnSchema> {
    let rules = schemas.ident_rules();
    let ctes = extract_cte_columns(namespace, &select_stmt.with, schemas, outer_ctes)?;

    let mut tables = Vec::new();
    let mut columns = Vec::new();

    let (from, select_columns) = match &select_stmt.body.select {
        ast::OneSelect::Select { from, columns, .. } => (from, columns),
        // As in SQLite, the columns of VALUES are named column1, column2 and
        // so on, and the first row gives their types.
        ast::OneSelect::Values(rows) => {
            let columns = rows.first().map_or_else(Vec::new, |row| {
                row.iter()
                    .enumerate()
                    .map(|(index, expr)| {
                        view_result_column(expr, &[], format!("column{}", index + 1))
                    })
                    .collect()
            });
            return Ok(ViewColumnSchema { tables, columns });
        }
    };

    let sources = from
        .as_ref()
        .map(|from| view_sources_from_clause(namespace, from, schemas, &ctes, &mut tables))
        .transpose()?
        .unwrap_or_default();

    for result_column in select_columns {
        match result_column {
            ast::ResultColumn::Expr(expr, alias) => {
                let alias = alias
                    .as_ref()
                    .filter(|alias| !matches!(alias, ast::As::ImplicitColumnName(_)))
                    .map(|alias| alias.name().as_str().to_string());
                let named_by_alias = alias.is_some();
                let name = alias
                    .or_else(|| view_column_reference_name(rules, expr, &sources))
                    .unwrap_or_else(|| expr.to_string());
                let mut column = view_result_column(expr, &sources, name);
                if named_by_alias {
                    column.named_by_source = false;
                }
                columns.push(column);
            }
            ast::ResultColumn::Star => {
                let mut expanded = expand_view_star(&sources);
                if expanded.is_empty() {
                    expanded.push(ViewColumn::unresolved_star());
                }
                columns.extend(expanded);
            }
            ast::ResultColumn::TableStar(table_ref) => {
                if let Some(source_index) = sources.iter().position(|source| {
                    source.qualifiers.iter().any(|candidate| {
                        crate::schema::ident::same(rules, candidate, table_ref.as_str())
                    })
                }) {
                    for source_column in sources[source_index]
                        .columns
                        .iter()
                        .filter(|column| !column.column.hidden())
                    {
                        columns.push(view_star_column(&sources, source_index, source_column));
                    }
                }
            }
        }
    }

    Ok(ViewColumnSchema { tables, columns })
}

pub(crate) fn extract_cte_columns(
    namespace: NamespaceId,
    with: &Option<ast::With>,
    schemas: SourceSchemas,
    outer_ctes: &HashMap<String, ViewColumnSchema>,
) -> Result<HashMap<String, ViewColumnSchema>> {
    let mut ctes = outer_ctes.clone();
    let Some(with) = with else {
        return Ok(ctes);
    };
    let names: Vec<String> = with
        .ctes
        .iter()
        .map(|cte| normalize_ident(schemas.ident_rules(), cte.tbl_name.as_str()))
        .collect();
    // As in SQLite, the SELECT of a CTE reads each CTE of its WITH clause,
    // also a later one, as `t` in `WITH u AS (SELECT a FROM t), t AS
    // (SELECT 5 AS a) SELECT a FROM u`. So the columns of a CTE are found
    // after the columns of the CTEs that it reads.
    let mut states = vec![CteState::Unread; with.ctes.len()];
    for index in 0..with.ctes.len() {
        add_cte_columns(
            namespace,
            with,
            &names,
            index,
            schemas,
            &mut states,
            &mut ctes,
        )?;
    }
    Ok(ctes)
}

/// How far [add_cte_columns] got with a CTE.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CteState {
    Unread,
    Reading,
    Read,
}

/// Adds the columns of the CTE `index` of `with`, whose CTEs have the
/// normalized names `names`, to `ctes`, after the columns of the CTEs of
/// `with` that its SELECT reads. In a cycle of CTEs, which SQLite refuses,
/// the SELECT of a CTE reads only the CTEs that are not in the cycle.
fn add_cte_columns(
    namespace: NamespaceId,
    with: &ast::With,
    names: &[String],
    index: usize,
    schemas: SourceSchemas,
    states: &mut [CteState],
    ctes: &mut HashMap<String, ViewColumnSchema>,
) -> Result<()> {
    if states[index] != CteState::Unread {
        return Ok(());
    }
    states[index] = CteState::Reading;
    let cte = &with.ctes[index];
    let mut read: Vec<usize> = referenced_tables(schemas.ident_rules(), &cte.select)
        .into_iter()
        .filter(|(qualifier, _)| qualifier.is_none())
        .filter_map(|(_, name)| names.iter().position(|cte_name| *cte_name == name))
        .filter(|&read| read != index)
        .collect();
    read.sort_unstable();
    for read in read {
        add_cte_columns(namespace, with, names, read, schemas, states, ctes)?;
    }
    let mut derived = extract_view_columns_inner(namespace, &cte.select, schemas, ctes)?;
    derived.rename_columns(&cte.columns);
    ctes.insert(names[index].clone(), derived);
    states[index] = CteState::Read;
    Ok(())
}

/// The names of the columns of `select_table`, as the statements wrote them.
pub(crate) fn select_table_column_names(
    namespace: NamespaceId,
    select_table: &ast::SelectTable,
    schemas: SourceSchemas,
    ctes: &HashMap<String, ViewColumnSchema>,
) -> Result<Vec<String>> {
    let source =
        view_source_from_select_table(namespace, select_table, schemas, ctes, &mut Vec::new())?;
    Ok(source
        .columns
        .iter()
        .map(|column| column.column.name.clone())
        .collect())
}

/// Whether RENAME COLUMN of the column `old_column` of a table for which
/// `is_target` is true gives the column of `select_table` that has the name
/// `old_column` a new name, see [takes_renamed_column_name].
pub(crate) fn select_table_takes_renamed_column(
    namespace: NamespaceId,
    select_table: &ast::SelectTable,
    schemas: SourceSchemas,
    ctes: &HashMap<String, ViewColumnSchema>,
    old_column: &str,
    is_target: &dyn Fn(&ViewTable) -> bool,
) -> Result<bool> {
    let mut tables = Vec::new();
    let source =
        view_source_from_select_table(namespace, select_table, schemas, ctes, &mut tables)?;
    let rules = schemas.ident_rules();
    match source
        .columns
        .iter()
        .find(|column| same(rules, &column.column.name, old_column))
    {
        Some(column) => Ok(takes_renamed_column_name(
            schemas, namespace, &tables, column, old_column, is_target,
        )),
        None => Ok(false),
    }
}

/// Whether RENAME COLUMN of the column `old_column` of a table for which
/// `is_target` is true gives `column` a new name. `column` is a column of a
/// [ViewColumnSchema] with the tables `tables`, whose names are looked up in
/// `namespace` of `schemas`. A column takes the new name when it has the
/// name of the column that it reads (see [ViewColumn::named_by_source]), and
/// that column is the renamed column, or a column of a view that takes the
/// new name.
pub(super) fn takes_renamed_column_name(
    schemas: SourceSchemas,
    namespace: NamespaceId,
    tables: &[ViewTable],
    column: &ViewColumn,
    old_column: &str,
    is_target: &dyn Fn(&ViewTable) -> bool,
) -> bool {
    let rules = schemas.ident_rules();
    // The table that `column` reads, when the column has the old name and
    // has it from that table.
    let read_table = |tables: &[ViewTable], column: &ViewColumn| {
        (column.named_by_source
            && column.table_index != usize::MAX
            && same(rules, &column.column.name, old_column))
        .then(|| tables[column.table_index].clone())
    };
    let Some(mut table) = read_table(tables, column) else {
        return false;
    };
    let mut schemas = schemas;
    let mut namespace = namespace;
    let mut views_seen = HashSet::default();
    loop {
        if is_target(&table) {
            return true;
        }
        let Location {
            schemas: view_schemas,
            namespace: view_namespace,
            other_database,
        } = schemas.locate(namespace, table.db_name.as_deref(), &table.name);
        let Some(view) = view_schemas.schema.get_view(view_namespace, &table.name) else {
            return false;
        };
        // A column list names each column of the view. A view that is
        // defined through itself has no column to follow. Only the schemas
        // of a view of temp read the other databases, so the key tells a
        // view of temp from a view of another database with the same name.
        if !view.explicit_columns.is_empty()
            || !views_seen.insert((
                view_schemas.is_of_temp(),
                view_namespace,
                table.name.clone(),
            ))
        {
            return false;
        }
        // A view whose columns cannot be found has no column to follow.
        let Ok(view_columns) = extract_view_columns_inner(
            view_namespace,
            &view.select_stmt,
            view_schemas,
            &HashMap::default(),
        ) else {
            return false;
        };
        let next = view_columns
            .columns
            .iter()
            .find(|column| same(rules, &column.column.name, old_column))
            .and_then(|column| read_table(&view_columns.tables, column));
        let Some(mut next) = next else {
            return false;
        };
        // A table that a view of another database reads is in that
        // database, also for a TEMP trigger that has a table with the same
        // name, so `is_target` gets the name of that database.
        if let Some(database) = other_database {
            next.db_name.get_or_insert_with(|| database.to_string());
        }
        table = next;
        schemas = view_schemas;
        namespace = view_namespace;
    }
}

/// The name of `expr` if it is a column reference, which
/// [extract_column_name_from_expr] gives. A bare name that no source has is
/// not a column reference but a double-quoted string, as in SQLite, and the
/// text as written names the column.
///
/// FIXME: A source that was not found, such as a table of main that a TEMP
/// view reads, can have the column. Thus a bare double-quoted name can be a
/// column or a string. Such a name does not skip COLLATE, so that it keeps
/// the name that it had before COLLATE was skipped: `"x"` is named x, as a
/// column, and `"x" COLLATE nocase` by its text, as a string. When the
/// tables of main are found here, SQLite's name replaces both.
fn view_column_reference_name(
    rules: &dyn IdentRules,
    expr: &ast::Expr,
    sources: &[ViewSource],
) -> Option<String> {
    let reference = skip_parens_and_collate(expr);
    if let Some(rowid) = view_rowid_column(reference, sources) {
        return Some(rowid.column.name);
    }
    if let ast::Expr::Id(name) = reference {
        if view_referenced_column(reference, sources).is_none() {
            let all_sources_found = sources.iter().all(|source| !source.columns.is_empty());
            let under_collate = !matches!(unwrap_parens(expr), Ok(ast::Expr::Id(_)));
            if all_sources_found || (name.quoted_with('"') && under_collate) {
                return None;
            }
        }
    }
    extract_column_name_from_expr(rules, expr)
}

/// The column named `name` that the result column `expr` gives a view.
fn view_result_column(expr: &ast::Expr, sources: &[ViewSource], name: String) -> ViewColumn {
    if let Some(mut column) = view_referenced_column(expr, sources) {
        column.column.name = name;
        return column;
    }
    let ty_str = view_affinity_type_name(view_expression_affinity(expr, sources));
    let (ty, _) = type_from_name(ty_str);
    ViewColumn {
        table_index: usize::MAX,
        named_by_source: false,
        column: Column::new(
            name,
            ty_str.to_string(),
            None,
            None,
            ty,
            None,
            ColDef::default(),
        ),
    }
}

fn rules_of_sources(sources: &[ViewSource]) -> &'static dyn IdentRules {
    sources
        .first()
        .map_or_else(SqliteIdentRules::get, |source| source.rules)
}

fn view_referenced_column(expr: &ast::Expr, sources: &[ViewSource]) -> Option<ViewColumn> {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            view_referenced_column(&exprs[0], sources)
        }
        ast::Expr::Id(column_name) => resolve_view_column(sources, column_name.as_str())
            .or_else(|| view_rowid_column(expr, sources)),
        ast::Expr::Qualified(qualifier, column_name) => sources
            .iter()
            .find(|source| {
                source
                    .qualifiers
                    .iter()
                    .any(|candidate| same(source.rules, candidate, qualifier.as_str()))
            })
            .and_then(|source| {
                source
                    .columns
                    .iter()
                    .find(|column| same(source.rules, &column.column.name, column_name.as_str()))
            })
            .map(view_output_column)
            .or_else(|| view_rowid_column(expr, sources)),
        _ => None,
    }
}

/// The column that `expr` reads when it is a name of the rowid, `rowid`,
/// `oid` or `_rowid_`, that no column of the sources has, as SQLite's
/// lookupName finds it: the rowid of the source that the qualifier names, or
/// without a qualifier, of the only source that has a rowid.
fn view_rowid_column(expr: &ast::Expr, sources: &[ViewSource]) -> Option<ViewColumn> {
    let names_rowid = |name: &ast::Name| {
        ROWID_STRS
            .iter()
            .any(|rowid| name.as_str().eq_ignore_ascii_case(rowid))
    };
    let has_column = |source: &ViewSource, name: &ast::Name| {
        source
            .columns
            .iter()
            .any(|column| same(source.rules, &column.column.name, name.as_str()))
    };
    let rowid = match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            return view_rowid_column(&exprs[0], sources)
        }
        ast::Expr::Id(name) if names_rowid(name) => {
            if sources.iter().any(|source| has_column(source, name)) {
                return None;
            }
            let mut rowids = sources.iter().filter_map(|source| source.rowid.as_ref());
            let rowid = rowids.next()?;
            if rowids.next().is_some() {
                return None;
            }
            rowid
        }
        ast::Expr::Qualified(qualifier, name) if names_rowid(name) => {
            let source = sources.iter().find(|source| {
                source
                    .qualifiers
                    .iter()
                    .any(|candidate| same(source.rules, candidate, qualifier.as_str()))
            })?;
            if has_column(source, name) {
                return None;
            }
            source.rowid.as_ref()?
        }
        _ => return None,
    };
    Some(view_output_column(rowid))
}

fn view_expression_affinity(expr: &ast::Expr, sources: &[ViewSource]) -> Affinity {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            view_expression_affinity(&exprs[0], sources)
        }
        ast::Expr::Collate(inner, _) => view_expression_affinity(inner, sources),
        ast::Expr::Cast { type_name, .. } => {
            Affinity::affinity(type_name.as_ref().map_or("", |type_name| &type_name.name))
        }
        _ => view_referenced_column(expr, sources).map_or(Affinity::None, |column| {
            Affinity::affinity(&column.column.ty_str)
        }),
    }
}

fn view_affinity_type_name(affinity: Affinity) -> &'static str {
    match affinity {
        Affinity::None => "",
        Affinity::Blob => "BLOB",
        Affinity::Integer => "INT",
        Affinity::Real => "REAL",
        Affinity::Text => "TEXT",
        Affinity::Numeric => "NUM",
    }
}

/// Extract column information from a SELECT statement for view creation.
///
/// Bare-star expansion follows the join's visible row shape: columns merged
/// by NATURAL or USING appear once, while `table.*` still includes every
/// column from that particular source. A later RIGHT or FULL JOIN can change
/// which source supplies a merged column.
///
/// `namespace` is the namespace of the view, where the names of its body
/// that have no qualifier are looked up.
pub fn extract_view_columns(
    namespace: NamespaceId,
    select_stmt: &ast::Select,
    schema: &Schema,
) -> Result<ViewColumnSchema> {
    extract_view_columns_inner(
        namespace,
        select_stmt,
        SourceSchemas::of(schema),
        &HashMap::default(),
    )
}

/// The columns of `view`, a view of `namespace`, as its body gives them when
/// it finds its tables and views in `schemas`. [View::columns] has the
/// columns that the schema of the view alone gave when the view was built,
/// so a TEMP view that reads a table of main has none of them there.
pub(crate) fn columns_of_view(
    namespace: NamespaceId,
    view: &View,
    schemas: SourceSchemas,
) -> Result<crate::alloc::Vec<Column>> {
    let mut columns =
        extract_view_columns_inner(namespace, &view.select_stmt, schemas, &HashMap::default())?;
    // A column list names the columns, as [ViewColumnSchema::rename_columns]
    // does.
    for (view_column, name) in columns.columns.iter_mut().zip(&view.explicit_columns) {
        view_column.column.name.clone_from(name);
    }
    columns.flat_columns()
}

/// The tables `select` reads, each with the namespace it is written
/// with, if any. A name that is a CTE of the select is not a table.
pub fn referenced_tables(
    rules: &dyn IdentRules,
    select: &ast::Select,
) -> std::vec::Vec<(Option<String>, String)> {
    struct TablesRead<'a> {
        rules: &'a dyn IdentRules,
        /// The names of the CTEs of each enclosing WITH clause.
        ctes_in_scope: Vec<Vec<String>>,
        tables: HashSet<(Option<String>, String)>,
    }

    impl AstVisitor for TablesRead<'_> {
        fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
            Ok(WalkControl::Continue)
        }

        fn table(&mut self, name: &ast::QualifiedName) -> Result<()> {
            let table = normalize_ident(self.rules, name.name.as_str());
            let qualifier = name
                .namespace
                .as_ref()
                .map(|qualifier| normalize_ident(self.rules, qualifier.as_str()));
            let is_cte =
                qualifier.is_none() && self.ctes_in_scope.iter().flatten().any(|cte| *cte == table);
            if !is_cte {
                self.tables.insert((qualifier, table));
            }
            Ok(())
        }

        fn enter_with(&mut self, with: &ast::With) {
            self.ctes_in_scope.push(
                with.ctes
                    .iter()
                    .map(|cte| normalize_ident(self.rules, cte.tbl_name.as_str()))
                    .collect(),
            );
        }

        fn leave_with(&mut self) {
            self.ctes_in_scope.pop();
        }
    }

    let mut tables_read = TablesRead {
        rules,
        ctes_in_scope: Vec::new(),
        tables: HashSet::default(),
    };
    visit_select(select, &mut tables_read).expect("collecting the tables of a query cannot fail");
    tables_read.tables.into_iter().collect()
}
