use crate::join::{JoinInfo, JoinType};
use smallvec::SmallVec;
use thiserror::Error;
use turso_ast::{Expr, TableInternalId};

pub const ROWID_STRS: [&str; 3] = ["rowid", "_rowid_", "oid"];

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum NameError {
    #[error("no such column: {0}")]
    NoSuchColumn(String),
    #[error("ambiguous column name: {0}")]
    AmbiguousColumn(String),
    #[error("ambiguous reference to {0} in USING()")]
    AmbiguousUsing(String),
}

/// A FROM item that an unqualified name can resolve against.
pub trait NameSource {
    fn internal_id(&self) -> TableInternalId;

    /// The name that qualifies the columns of the source: its alias, or its table name.
    fn identifier(&self) -> &str;

    fn join_info(&self) -> Option<&JoinInfo>;

    fn lookup_column(&self, name: &str, include_rowid_names: bool) -> ColumnLookup;

    fn is_rowid_alias(&self, column_index: usize) -> bool;
}

/// A bound column and all table columns that can supply its value.
///
/// The source list lets the planner keep each required table column available.
/// This is necessary when FULL JOIN produces a value from several sources.
pub struct ResolvedColumn {
    /// The expression that returns the visible column value.
    pub expr: Expr,
    /// The table columns that the expression reads.
    pub source_columns: SmallVec<[(TableInternalId, usize); 4]>,
}

/// Like [unqualified_column_sources], with the tables in `excluded` having no columns.
pub fn resolve_unqualified_column_except<S: NameSource>(
    tables: &[S],
    column_name: &str,
    excluded: &[TableInternalId],
) -> Result<Option<ResolvedColumn>, NameError> {
    let lookup = |table: &S, include_rowid_names: bool| {
        if excluded.contains(&table.internal_id()) {
            return ColumnLookup::Missing;
        }
        table.lookup_column(column_name, include_rowid_names)
    };
    let has_declared_column = ROWID_STRS
        .iter()
        .any(|name| name.eq_ignore_ascii_case(column_name))
        && tables
            .iter()
            .any(|table| !matches!(lookup(table, false), ColumnLookup::Missing));
    let found = unqualified_column_sources(
        tables,
        column_name,
        |table| table.join_info(),
        |table| lookup(table, !has_declared_column),
    );
    if found.ambiguous {
        return Err(NameError::AmbiguousColumn(column_name.to_string()));
    }
    Ok((!found.sources.is_empty()).then(|| {
        merge_columns(
            found
                .sources
                .into_iter()
                .map(|(table_index, column_index)| {
                    let table = &tables[table_index];
                    (
                        table.internal_id(),
                        column_index,
                        table.is_rowid_alias(column_index),
                    )
                }),
        )
    }))
}

/// The FROM sources that supply an unqualified column.
pub struct UnqualifiedColumnSources {
    /// `(source index, column index)` pairs, first source first. Empty when no
    /// source has the column.
    pub sources: SmallVec<[(usize, usize); 4]>,
    /// Whether the name is ambiguous. `sources` then holds the copies found
    /// before the ambiguity.
    pub ambiguous: bool,
}

/// The result of looking up an unqualified column name in one FROM source.
pub enum ColumnLookup {
    Found(usize),
    Missing,
    /// The source has more than one column with this name. A parenthesized
    /// join can keep a copy of the name from each joined table.
    Ambiguous,
}

/// Find the FROM sources that supply an unqualified column, from left to right.
///
/// INNER and LEFT JOIN USING keep the copy found so far. RIGHT JOIN USING
/// replaces it, because the left copy is NULL in an unmatched right row. FULL
/// JOIN USING adds a fallback, because either copy can be NULL.
///
/// As in SQLite, an ambiguous name is only ambiguous if no later RIGHT JOIN
/// replaces it with USING:
///
/// ```sql
/// SELECT a FROM (SELECT 1 AS a, 2 AS a) AS s RIGHT JOIN t3 USING(a); -- t3.a
/// SELECT a FROM (SELECT 1 AS a, 2 AS a) AS s, t3;  -- ambiguous column name: a
/// ```
///
/// Query binding and view metadata both use this, so their results agree.
pub fn unqualified_column_sources<'a, S>(
    sources: &'a [S],
    column_name: &str,
    join_info: impl Fn(&'a S) -> Option<&'a JoinInfo>,
    lookup: impl Fn(&'a S) -> ColumnLookup,
) -> UnqualifiedColumnSources {
    let mut found = SmallVec::new();
    let mut ambiguous = false;
    for (source_index, source) in sources.iter().enumerate() {
        let already_found = !found.is_empty() || ambiguous;
        let using_join_type = join_info(source)
            .filter(|join_info| join_info.merges_column(column_name))
            .map(|join_info| join_info.join_type);
        if already_found && matches!(using_join_type, Some(JoinType::Inner | JoinType::LeftOuter)) {
            continue;
        }
        let column_index = match lookup(source) {
            ColumnLookup::Found(column_index) => column_index,
            ColumnLookup::Missing => continue,
            ColumnLookup::Ambiguous => {
                ambiguous = true;
                continue;
            }
        };

        if !already_found {
            found.push((source_index, column_index));
            continue;
        }

        match using_join_type {
            // A repeated name is valid only when this source merged it with USING.
            None => ambiguous = true,
            Some(JoinType::RightOuter) => {
                found.clear();
                ambiguous = false;
                found.push((source_index, column_index));
            }
            Some(JoinType::FullOuter) => found.push((source_index, column_index)),
            Some(JoinType::Inner | JoinType::LeftOuter | JoinType::Semi | JoinType::Anti) => {}
        }
    }
    UnqualifiedColumnSources {
        sources: found,
        ambiguous,
    }
}

/// Find the earlier FROM sources that a USING or NATURAL join compares with.
///
/// Returns `(source index, column index)` pairs; an empty list means no
/// earlier source has the column. Without a RIGHT or FULL JOIN in the FROM
/// list, SQLite compares only the first copy. With one, every copy after the
/// first must have been merged by an earlier USING, as in
/// `sqlite3ProcessJoin` (select.c):
///
/// ```sql
/// SELECT * FROM t1 JOIN t2 USING(a) JOIN t3 USING(a) RIGHT JOIN t4 ON 1;  -- ok
/// SELECT * FROM t1 JOIN t2 ON 1 JOIN t3 USING(a) RIGHT JOIN t4 ON 1;
/// -- ambiguous reference to a in USING()
/// ```
///
/// The planner and view metadata both use this, so they report the same errors.
pub fn left_using_column_sources<'a, S>(
    sources: &'a [S],
    column_name: &str,
    has_right_or_full_join: bool,
    join_info: impl Fn(&'a S) -> Option<&'a JoinInfo>,
    column_index: impl Fn(&'a S) -> Option<usize>,
) -> Result<SmallVec<[(usize, usize); 4]>, NameError> {
    let mut found = SmallVec::<[(usize, usize); 4]>::new();
    for (source_index, source) in sources.iter().enumerate() {
        let Some(column_index) = column_index(source) else {
            continue;
        };
        if !found.is_empty() && !has_right_or_full_join {
            break;
        }
        if !found.is_empty()
            && !join_info(source).is_some_and(|join_info| join_info.merges_column(column_name))
        {
            return Err(NameError::AmbiguousUsing(column_name.to_string()));
        }
        found.push((source_index, column_index));
    }
    Ok(found)
}

/// Build the value of a USING column from the table columns that can supply it.
///
/// One source gives a plain column. Several sources give an
/// [Expr::MergedColumn], which returns the first non-NULL source value.
pub fn merge_columns(
    sources: impl IntoIterator<Item = (TableInternalId, usize, bool)>,
) -> ResolvedColumn {
    let column_expr =
        |table_id: TableInternalId, column_index: usize, is_rowid_alias: bool| Expr::Column {
            database: None,
            table: table_id,
            column: column_index,
            is_rowid_alias,
        };
    let mut sources = sources.into_iter();
    let (table_id, column_index, is_rowid_alias) = sources
        .next()
        .expect("a merged column has at least one source");
    let mut source_columns = SmallVec::new();
    source_columns.push((table_id, column_index));
    let first = column_expr(table_id, column_index, is_rowid_alias);
    let Some((table_id, column_index, is_rowid_alias)) = sources.next() else {
        return ResolvedColumn {
            expr: first,
            source_columns,
        };
    };
    source_columns.push((table_id, column_index));
    let mut expressions = vec![
        Box::new(first),
        Box::new(column_expr(table_id, column_index, is_rowid_alias)),
    ];
    for (table_id, column_index, is_rowid_alias) in sources {
        expressions.push(Box::new(column_expr(
            table_id,
            column_index,
            is_rowid_alias,
        )));
        source_columns.push((table_id, column_index));
    }
    ResolvedColumn {
        expr: Expr::MergedColumn(expressions),
        source_columns,
    }
}

/// Bind `table_name.column_name` against the sources that `table_name` names.
pub fn resolve_qualified_column<S: NameSource>(
    tables: &[S],
    table_name: &str,
    column_name: &str,
) -> Result<Option<ResolvedColumn>, NameError> {
    let mut found = None;
    for table in tables
        .iter()
        .filter(|table| table.identifier().eq_ignore_ascii_case(table_name))
    {
        let ColumnLookup::Found(column_index) = table.lookup_column(column_name, false) else {
            continue;
        };
        if found.is_some() {
            return Err(NameError::AmbiguousColumn(column_name.to_string()));
        }
        found = Some(merge_columns([(
            table.internal_id(),
            column_index,
            table.is_rowid_alias(column_index),
        )]));
    }
    Ok(found)
}
