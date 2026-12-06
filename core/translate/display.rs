use crate::ast::{fmt::ToSqlContext, SortOrder, TableInternalId};
use core::fmt;
use std::fmt::{Display, Formatter};

use crate::translate::plan::TableReferences;

use super::plan::{
    Aggregate, DeletePlan, MultiIndexScanOp, Operation, Plan, Scan, Search, SeekDef, SelectPlan,
    SetOperation, UpdatePlan,
};

fn fmt_order_by_item(
    f: &mut fmt::Formatter<'_>,
    expr: &impl fmt::Display,
    dir: SortOrder,
    nulls: Option<crate::ast::NullsOrder>,
) -> fmt::Result {
    let dir_str = match dir {
        SortOrder::Asc => "ASC",
        SortOrder::Desc => "DESC",
    };
    match nulls {
        Some(crate::ast::NullsOrder::First) => {
            writeln!(f, "  - {expr} {dir_str} NULLS FIRST")
        }
        Some(crate::ast::NullsOrder::Last) => writeln!(f, "  - {expr} {dir_str} NULLS LAST"),
        None => writeln!(f, "  - {expr} {dir_str}"),
    }
}

/// Build SQLite-style constraint annotation string for an index seek.
/// e.g. "(label=? AND fromId>?)"
pub(crate) fn seek_constraint_annotation(
    index: Option<&crate::schema::Index>,
    seek_def: &SeekDef,
) -> String {
    let parts = super::eqp::seek_constraint_parts(index, seek_def);
    if parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", parts.join(" AND "))
    }
}

impl Display for Aggregate {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let args_str = self
            .args
            .iter()
            .map(|arg| arg.to_string())
            .collect::<Vec<String>>()
            .join(", ");
        write!(f, "{:?}({})", self.func, args_str)
    }
}

/// For EXPLAIN QUERY PLAN
impl Display for Plan {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Select(select_plan) => select_plan.fmt(f),
            Self::CompoundSelect {
                left,
                right_most,
                limit,
                offset,
                order_by,
            } => {
                for (plan, operator) in left {
                    plan.fmt(f)?;
                    writeln!(f, "{operator}")?;
                }
                right_most.fmt(f)?;
                if let Some(limit) = limit {
                    writeln!(f, "LIMIT: {limit}")?;
                }
                if let Some(offset) = offset {
                    writeln!(f, "OFFSET: {offset}")?;
                }
                if let Some(order_by) = order_by {
                    writeln!(f, "ORDER BY:")?;
                    for (expr, dir, nulls, _) in order_by {
                        fmt_order_by_item(f, expr, *dir, *nulls)?;
                    }
                }
                Ok(())
            }
            Self::RecursiveCte(plan) => {
                writeln!(f, "RECURSIVE CTE {}", plan.name)?;
                writeln!(f, "INITIAL QUERY:")?;
                plan.initial_query.fmt(f)?;
                writeln!(f, "RECURSIVE QUERY:")?;
                plan.recursive_query.fmt(f)
            }
            Self::Delete(delete_plan) => delete_plan.fmt(f),
            Self::Update(update_plan) => update_plan.fmt(f),
        }
    }
}

impl Display for SelectPlan {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        writeln!(f, "QUERY PLAN")?;

        // Print each table reference with appropriate indentation based on join depth
        for (i, member) in self.join_order.iter().enumerate() {
            let reference = &self.table_references.joined_tables()[member.original_idx];
            let is_last = i == self.join_order.len() - 1;
            let indent = if i == 0 {
                if is_last { "`--" } else { "|--" }.to_string()
            } else {
                format!(
                    "   {}{}",
                    "|  ".repeat(i - 1),
                    if is_last { "`--" } else { "|--" }
                )
            };

            match &reference.op {
                Operation::Scan(scan) => {
                    let table_name = reference.table.legacy_name();
                    let table_name = if table_name == reference.identifier {
                        table_name
                    } else {
                        format!("{} AS {}", table_name, reference.identifier)
                    };

                    match scan {
                        Scan::BTreeTable { index, .. } => {
                            if let Some(index) = index {
                                if reference.utilizes_covering_index() {
                                    writeln!(
                                        f,
                                        "{indent}SCAN {table_name} USING COVERING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                } else {
                                    writeln!(
                                        f,
                                        "{indent}SCAN {table_name} USING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                }
                            } else {
                                writeln!(f, "{indent}SCAN {table_name}")?;
                            }
                        }
                        Scan::VirtualTable { .. }
                        | Scan::Subquery { .. }
                        | Scan::RecursiveCteInput => {
                            writeln!(f, "{indent}SCAN {table_name}")?;
                        }
                    }
                }
                Operation::Search(search) => {
                    let left_join_suffix = if member.is_outer { " LEFT-JOIN" } else { "" };
                    match search {
                        Search::RowidEq { .. }
                        | Search::Seek { index: None, .. }
                        | Search::InSeek { index: None, .. } => {
                            let constraints = match search {
                                Search::Seek { seek_def, .. } => {
                                    seek_constraint_annotation(None, seek_def)
                                }
                                _ => " (rowid=?)".to_string(),
                            };
                            writeln!(
                                f,
                                "{indent}SEARCH {} USING INTEGER PRIMARY KEY{constraints}{left_join_suffix}",
                                reference.identifier
                            )?;
                        }
                        Search::Seek {
                            index: Some(index),
                            seek_def,
                        } => {
                            let constraints = seek_constraint_annotation(Some(index), seek_def);
                            let covering = if reference.utilizes_covering_index() {
                                "COVERING "
                            } else {
                                ""
                            };
                            writeln!(
                                f,
                                "{indent}SEARCH {} USING {covering}INDEX {}{constraints}{left_join_suffix}",
                                reference.identifier, index.name.as_str()
                            )?;
                        }
                        Search::InSeek {
                            index: Some(index), ..
                        } => {
                            let constraint = if let Some(col) = index.columns.first() {
                                format!(" ({}=?)", col.name)
                            } else {
                                String::new()
                            };
                            let covering = if reference.utilizes_covering_index() {
                                "COVERING "
                            } else {
                                ""
                            };
                            writeln!(
                                f,
                                "{indent}SEARCH {} USING {covering}INDEX {}{constraint}{left_join_suffix}",
                                reference.identifier, index.name.as_str()
                            )?;
                        }
                    }
                }
                Operation::IndexMethodQuery(query) => {
                    let index_method = query.index.index_method.as_ref().unwrap();
                    writeln!(
                        f,
                        "{}QUERY INDEX METHOD {}",
                        indent,
                        index_method.definition().method_name
                    )?;
                }
                Operation::HashJoin(_) => {
                    writeln!(f, "{indent}HASH JOIN")?;
                }
                Operation::MultiIndexScan(multi_idx) => {
                    write_multi_index_scan(f, &indent, &reference.identifier, multi_idx)?;
                    writeln!(f, " ")?;
                }
            }
        }
        if self.distinctness.is_distinct() {
            writeln!(f, "USE HASH TABLE FOR DISTINCT")?;
        }
        Ok(())
    }
}

impl Display for DeletePlan {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        writeln!(f, "QUERY PLAN")?;

        // Delete plan should only have one table reference
        if let Some(reference) = self.table_references.joined_tables().first() {
            let indent = "`--";

            match &reference.op {
                Operation::Scan(scan) => {
                    let table_name = reference.table.legacy_name();
                    let table_name = if table_name == reference.identifier {
                        table_name
                    } else {
                        format!("{} AS {}", table_name, reference.identifier)
                    };

                    match scan {
                        Scan::BTreeTable { index, .. } => {
                            if let Some(index) = index {
                                if reference.utilizes_covering_index() {
                                    writeln!(
                                        f,
                                        "{indent}DELETE FROM {table_name} USING COVERING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                } else {
                                    writeln!(
                                        f,
                                        "{indent}DELETE FROM {table_name} USING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                }
                            } else {
                                writeln!(f, "{indent}DELETE FROM {table_name}")?;
                            }
                        }
                        Scan::VirtualTable { .. }
                        | Scan::Subquery { .. }
                        | Scan::RecursiveCteInput => {
                            writeln!(f, "{indent}DELETE FROM {table_name}")?;
                        }
                    }
                }
                Operation::Search(search) => match search {
                    Search::RowidEq { .. }
                    | Search::Seek { index: None, .. }
                    | Search::InSeek { index: None, .. } => {
                        let constraints = match search {
                            Search::Seek { seek_def, .. } => {
                                seek_constraint_annotation(None, seek_def)
                            }
                            _ => " (rowid=?)".to_string(),
                        };
                        writeln!(
                            f,
                            "{}SEARCH {} USING INTEGER PRIMARY KEY{constraints}",
                            indent, reference.identifier
                        )?;
                    }
                    Search::Seek {
                        index: Some(index), ..
                    } => {
                        writeln!(
                            f,
                            "{}SEARCH {} USING INDEX {}",
                            indent,
                            reference.identifier,
                            index.name.as_str()
                        )?;
                    }
                    Search::InSeek {
                        index: Some(index), ..
                    } => {
                        let constraint = if let Some(col) = index.columns.first() {
                            format!(" ({}=?)", col.name)
                        } else {
                            String::new()
                        };
                        writeln!(
                            f,
                            "{}SEARCH {} USING INDEX {}{constraint}",
                            indent,
                            reference.identifier,
                            index.name.as_str()
                        )?;
                    }
                },
                Operation::IndexMethodQuery(query) => {
                    let module = query.index.index_method.as_ref().unwrap();
                    writeln!(
                        f,
                        "{}QUERY MODULE {}",
                        indent,
                        module.definition().method_name
                    )?;
                }
                Operation::HashJoin(_) => {
                    unreachable!("Delete plan should not have hash joins");
                }
                Operation::MultiIndexScan(multi_idx) => {
                    write_multi_index_scan(f, indent, &reference.identifier, multi_idx)?;
                    writeln!(f)?;
                }
            }
        }
        Ok(())
    }
}

impl fmt::Display for UpdatePlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "QUERY PLAN")?;

        let read_scope_tables = self.build_read_scope_tables();

        for (i, reference) in read_scope_tables.joined_tables().iter().enumerate() {
            let is_last = i == read_scope_tables.joined_tables().len() - 1;
            let indent = if i == 0 {
                if is_last { "`--" } else { "|--" }.to_string()
            } else {
                format!(
                    "   {}{}",
                    "|  ".repeat(i - 1),
                    if is_last { "`--" } else { "|--" }
                )
            };

            match &reference.op {
                Operation::Scan(scan) => {
                    let table_name = reference.table.legacy_name();
                    let table_name = if table_name == reference.identifier {
                        table_name
                    } else {
                        format!("{} AS {}", table_name, reference.identifier)
                    };

                    match scan {
                        Scan::BTreeTable { index, .. } => {
                            let action = if i == 0 { "UPDATE" } else { "SCAN" };
                            if let Some(index) = index {
                                if reference.utilizes_covering_index() {
                                    writeln!(
                                        f,
                                        "{indent}{action} {table_name} USING COVERING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                } else {
                                    writeln!(
                                        f,
                                        "{indent}{action} {table_name} USING INDEX {}",
                                        index.name.as_str()
                                    )?;
                                }
                            } else {
                                writeln!(f, "{indent}{action} {table_name}")?;
                            }
                        }
                        Scan::VirtualTable { .. }
                        | Scan::Subquery { .. }
                        | Scan::RecursiveCteInput => {
                            if i == 0 {
                                writeln!(f, "{indent}UPDATE {table_name}")?;
                            } else {
                                writeln!(f, "{indent}SCAN {table_name}")?;
                            }
                        }
                    }
                }
                Operation::Search(search) => match search {
                    Search::RowidEq { .. }
                    | Search::Seek { index: None, .. }
                    | Search::InSeek { index: None, .. } => {
                        let constraints = match search {
                            Search::Seek { seek_def, .. } => {
                                seek_constraint_annotation(None, seek_def)
                            }
                            _ => " (rowid=?)".to_string(),
                        };
                        writeln!(
                            f,
                            "{}SEARCH {} USING INTEGER PRIMARY KEY{constraints}",
                            indent, reference.identifier
                        )?;
                    }
                    Search::Seek {
                        index: Some(index), ..
                    } => {
                        writeln!(
                            f,
                            "{}SEARCH {} USING INDEX {}",
                            indent,
                            reference.identifier,
                            index.name.as_str()
                        )?;
                    }
                    Search::InSeek {
                        index: Some(index), ..
                    } => {
                        let constraint = if let Some(col) = index.columns.first() {
                            format!(" ({}=?)", col.name)
                        } else {
                            String::new()
                        };
                        writeln!(
                            f,
                            "{}SEARCH {} USING INDEX {}{constraint}",
                            indent,
                            reference.identifier,
                            index.name.as_str()
                        )?;
                    }
                },
                Operation::IndexMethodQuery(query) => {
                    let module = query.index.index_method.as_ref().unwrap();
                    writeln!(
                        f,
                        "{}QUERY MODULE {}",
                        indent,
                        module.definition().method_name
                    )?;
                }
                Operation::HashJoin(_) => {
                    unreachable!("Update plan should not have hash joins");
                }
                Operation::MultiIndexScan(multi_idx) => {
                    write_multi_index_scan(f, &indent, &reference.identifier, multi_idx)?;
                    writeln!(f)?;
                }
            }
        }
        if let Some(ret) = &self.returning {
            writeln!(f, "RETURNING:")?;
            for col in ret {
                writeln!(f, "  - {}", col.expr)?;
            }
        }

        Ok(())
    }
}

fn write_multi_index_scan(
    f: &mut Formatter<'_>,
    indent: &str,
    table_identifier: &str,
    multi_idx: &MultiIndexScanOp,
) -> fmt::Result {
    let op_name = match multi_idx.set_op {
        SetOperation::Union => "MULTI-INDEX OR",
        SetOperation::Intersection { .. } => "MULTI-INDEX AND",
    };
    write!(f, "{indent}{op_name} {table_identifier} (")?;
    for (branch_idx, branch) in multi_idx.branches.iter().enumerate() {
        if branch_idx > 0 {
            f.write_str(", ")?;
        }
        let index_name = branch
            .index
            .as_ref()
            .map(|index| index.name.as_str())
            .unwrap_or("PRIMARY KEY");
        f.write_str(index_name)?;
    }
    f.write_str(")")
}

pub struct PlanContext<'a>(pub &'a [&'a TableReferences]);

// Definitely not perfect yet
impl ToSqlContext for PlanContext<'_> {
    fn get_column_name(&self, table_id: TableInternalId, col_idx: usize) -> Option<Option<&str>> {
        let (_, table) = self
            .0
            .iter()
            .find_map(|table_ref| table_ref.find_table_by_internal_id(table_id))?;
        let cols = table.columns();
        cols.get(col_idx)
            .map(|col| col.name.as_ref().map(|name| name.as_ref()))
    }

    fn get_table_name(&self, id: TableInternalId) -> Option<&str> {
        let table_ref = self
            .0
            .iter()
            .find(|table_ref| table_ref.find_table_by_internal_id(id).is_some())?;
        let joined_table = table_ref.find_joined_table_by_internal_id(id);
        let outer_query = table_ref.find_outer_query_ref_by_internal_id(id);
        match (joined_table, outer_query) {
            (Some(table), None) => Some(&table.identifier),
            (None, Some(table)) => Some(&table.identifier),
            (Some(table), Some(_)) => Some(&table.identifier),
            (None, None) => unreachable!(),
        }
    }
}
