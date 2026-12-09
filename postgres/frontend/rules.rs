//! The `_RETURN` rules of views: the rows of `pg_rewrite`.
//!
//! In PostgreSQL a view is a relation with an `INSTEAD SELECT` rule named
//! `_RETURN`, and `pg_depend` says that the rule is part of the view and
//! that it reads the relations of the query of the view.
//!
//! `pg_rewrite` is a catalog of [`crate::catalog_table`]. `CREATE VIEW`
//! inserts the row of the rule with the next oid of the database, after the
//! class row of the view, and a statement that drops a view deletes the
//! row. So the rule keeps its oid while the view exists. The load of the
//! schema state reads `oid` and `ev_class` of each row, and `pg_depend`
//! names each rule by that oid.
//!
//! `ev_action` is of the type `pg_node_tree` in PostgreSQL: the query tree
//! of the view, a form that only the server reads. The engine keeps the
//! query of a view in the SQL of the view, and changes that SQL when a
//! relation that the view reads gets a new name. So the stored form here
//! only names the view: `{"view_query":<oid of the view>}`. The overlay
//! of the catalog shows the current SQL of the view in place of it, because
//! no other catalog of the frontend gives that SQL: there is no `pg_views`
//! and no `pg_get_viewdef`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use turso_core::schema::{RelationKind, Schema};
use turso_core::{
    CatalogApply, CmdContext, Connection, Insn, LimboError, Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::{CatalogTable, PgRewrite};
use turso_pg_parser::sqlstate::SQLSTATE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::classes::{class_catalog, read_back_integer, ClassCatalog};
use crate::error::sqlstate_error;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const RULENAME_COLUMN: usize = 1;
const EV_CLASS_COLUMN: usize = 2;
const EV_TYPE_COLUMN: usize = 3;
const EV_ENABLED_COLUMN: usize = 4;
const IS_INSTEAD_COLUMN: usize = 5;
const EV_QUAL_COLUMN: usize = 6;
const EV_ACTION_COLUMN: usize = 7;

/// The name of the rule of a view.
const VIEW_RULE_NAME: &str = "_RETURN";

/// The stored form of `ev_action`: the oid of the view whose query the rule
/// holds.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredAction {
    view_query: i64,
}

/// The rule of each view, from the rows of `pg_rewrite`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ViewRules {
    /// The oid of the rule of each view, by the oid of the view.
    rule_by_view: BTreeMap<i64, i64>,
}

impl ViewRules {
    /// The rules of `rows`, the rows that [`schema_state_query`] read.
    /// Stored rows are input from disk, so an invalid row is corruption.
    pub(crate) fn from_rows(rows: &[Vec<Value>]) -> Result<Self> {
        let mut rules = Self::default();
        for row in rows {
            let (rule_oid, view_oid) = match row.as_slice() {
                [Value::Numeric(Numeric::Integer(rule)), Value::Numeric(Numeric::Integer(view))]
                    if *rule > 0 && *view > 0 =>
                {
                    (*rule, *view)
                }
                _ => {
                    return Err(LimboError::Corrupt(format!(
                        "{} has an invalid row: {row:?}",
                        PgRewrite::NAME
                    )))
                }
            };
            if rules.rule_by_view.insert(view_oid, rule_oid).is_some() {
                return Err(LimboError::Corrupt(format!(
                    "{} has two rules for the relation {view_oid}",
                    PgRewrite::NAME
                )));
            }
        }
        Ok(rules)
    }

    /// Checks that each rule is on a view of `classes` and that each view
    /// that a statement created has a rule.
    pub(crate) fn check(&self, classes: &ClassCatalog) -> Result<()> {
        for view_oid in self.rule_by_view.keys() {
            let is_view = classes
                .get_by_oid(*view_oid)
                .is_some_and(|class| class.relkind == RelationKind::View);
            if !is_view {
                return Err(LimboError::Corrupt(format!(
                    "{} has a rule for the relation {view_oid}, which is not a view",
                    PgRewrite::NAME
                )));
            }
        }
        let view_without_rule = classes.classes().find(|class| {
            class.relkind == RelationKind::View
                && class.oid >= FIRST_NORMAL_OBJECT_ID
                && !self.rule_by_view.contains_key(&class.oid)
        });
        if let Some(view) = view_without_rule {
            return Err(LimboError::Corrupt(format!(
                "view \"{}\" has no row in {}",
                view.relname,
                PgRewrite::NAME
            )));
        }
        Ok(())
    }

    /// The oid of the rule of the view with the oid `view_oid`.
    pub(crate) fn rule_of(&self, view_oid: i64) -> Option<i64> {
        self.rule_by_view.get(&view_oid).copied()
    }
}

/// The query that reads the oid and the view of each row of the stored
/// table of `pg_rewrite`, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgRewrite::NAME)
        .then(|| format!("SELECT oid, ev_class FROM {}", PgRewrite::NAME))
}

/// Puts the current SQL of the view in place of the stored form of
/// `ev_action` in `row`, a stored row of `pg_rewrite` that `conn` read.
pub(crate) fn read_stored_row(conn: &Connection, row: &mut [Value]) -> Result<()> {
    let Value::Text(stored) = &row[EV_ACTION_COLUMN] else {
        return Err(LimboError::Corrupt(format!(
            "a row of {} has an ev_action that is not text",
            PgRewrite::NAME
        )));
    };
    let view_oid = stored_action(stored.as_str()).ok_or_else(|| {
        LimboError::Corrupt(format!(
            "a row of {} has an invalid ev_action: {}",
            PgRewrite::NAME,
            stored.as_str()
        ))
    })?;
    // FIXME(pg-rewrite): PostgreSQL shows the query tree of the view
    // (pg_node_tree), and pg_get_expr refuses it with 22023 "input is a
    // query, not an expression". Here the column shows the SQL of the view,
    // which pg_get_expr prints. pg_get_viewdef and pg_views, which print the
    // query of a view, would replace it.
    let schema = conn.current_schema();
    let view = class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(view_oid))
        .and_then(|class| schema.get_view(class.relnamespace, &class.relname))
        .ok_or_else(|| {
            LimboError::Corrupt(format!(
                "{} has a rule for the relation {view_oid}, which is not a view",
                PgRewrite::NAME
            ))
        })?;
    row[EV_ACTION_COLUMN] = Value::build_text(view.select_stmt.to_string());
    Ok(())
}

/// The oid of the view that `stored`, a value of a `pg_node_tree` column,
/// names, when it is the stored form of `ev_action`.
fn stored_action(stored: &str) -> Option<i64> {
    serde_json::from_str::<StoredAction>(stored)
        .ok()
        .map(|action| action.view_query)
}

/// Emits the insert of the `_RETURN` rule of a new view. `view_oid_reg`
/// holds the oid of the view.
pub(crate) fn emit_new_view_rule(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view_oid_reg: usize,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::Copy {
        src_reg: view_oid_reg,
        dst_reg: row.column(EV_CLASS_COLUMN),
        extra_amount: 0,
    });
    // FIXME(pg-rewrite): PostgreSQL's _RETURN is an enabled INSTEAD SELECT
    // rule with no qualification (<>), and ev_action is the query tree of
    // the view. Here ev_action names the view. A PostgreSQL query tree of
    // the view would replace it.
    let texts = [
        (RULENAME_COLUMN, VIEW_RULE_NAME),
        // CMD_SELECT.
        (EV_TYPE_COLUMN, "1"),
        // RULE_FIRES_ON_ORIGIN.
        (EV_ENABLED_COLUMN, "O"),
        (EV_QUAL_COLUMN, "<>"),
    ];
    for (column, value) in texts {
        program.emit_insn(Insn::String8 {
            value: value.to_string(),
            dest: row.column(column),
        });
    }
    program.emit_int(1, row.column(IS_INSTEAD_COLUMN));
    // The text is the JSON of a `StoredAction` with the oid of the view,
    // which the statement only has in a register.
    let action = row.column(EV_ACTION_COLUMN);
    program.emit_insn(Insn::String8 {
        value: "{\"view_query\":".to_string(),
        dest: action,
    });
    program.emit_insn(Insn::Concat {
        lhs: action,
        rhs: view_oid_reg,
        dest: action,
    });
    let end_reg = program.emit_string8_new_reg("}".to_string());
    program.emit_insn(Insn::Concat {
        lhs: action,
        rhs: end_reg,
        dest: action,
    });
    writer.insert(program, &row);
    emit_catalog_apply(program, RuleCreated, vec![view_oid_reg, row.rowid]);
    Ok(())
}

/// Emits the deletion of the `_RETURN` rule of the view with the oid
/// `view_oid`.
pub(crate) fn emit_drop_view_rule(
    program: &mut ProgramBuilder,
    schema: &Schema,
    view_oid: i64,
) -> Result<()> {
    let rule_oid = view_rule_oid(schema, view_oid).ok_or_else(|| {
        LimboError::Corrupt(format!(
            "the view {view_oid} has no row in {}",
            PgRewrite::NAME
        ))
    })?;
    let writer = open_writer(program, schema)?;
    let oid_reg = program.alloc_register();
    program.emit_int(rule_oid, oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for the rule {rule_oid}", PgRewrite::NAME),
    );
    writer.delete(program, &row);
    emit_catalog_apply(program, RuleDropped { view_oid }, vec![]);
    Ok(())
}

/// The oid of the rule of the view with the oid `view_oid`, None when the
/// schema state is not loaded or the relation has no rule.
pub(crate) fn view_rule_oid(schema: &Schema, view_oid: i64) -> Option<i64> {
    schema_state(schema)?.rules.rule_of(view_oid)
}

/// Opens the stored table of `pg_rewrite` for writing.
fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgRewrite>())?.ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", PgRewrite::NAME),
            None,
        )
    })
}

/// The rule that the statement created. The values are the oid of the view
/// and the oid of the rule.
#[derive(Debug)]
struct RuleCreated;

impl CatalogApply for RuleCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let [view_oid, rule_oid] = values else {
            return Err(LimboError::InternalError(
                "a created rule carries the oid of its view and its own oid".to_string(),
            ));
        };
        let (view_oid, rule_oid) = (read_back_integer(view_oid)?, read_back_integer(rule_oid)?);
        change_schema_state(schema, |state| {
            let rules = std::sync::Arc::make_mut(&mut state.rules);
            assert!(
                rules.rule_by_view.insert(view_oid, rule_oid).is_none(),
                "the view {view_oid} already has a rule"
            );
            Ok(())
        })
    }
}

/// The rule of the view with the oid `view_oid`, which the statement
/// dropped.
#[derive(Debug)]
struct RuleDropped {
    view_oid: i64,
}

impl CatalogApply for RuleDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            std::sync::Arc::make_mut(&mut state.rules)
                .rule_by_view
                .remove(&self.view_oid);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_action_names_its_view() {
        assert_eq!(stored_action(r#"{"view_query":16390}"#), Some(16390));
        for other in [
            "SELECT a FROM t",
            "{}",
            r#"{"view_query":"x"}"#,
            r#"{"view_query":1,"sql":"x"}"#,
            r#"{"indexprs":16390}"#,
            r#"{"indpred":16390}"#,
            r#"{"expr":"1","sql":"1"}"#,
        ] {
            assert_eq!(stored_action(other), None, "{other}");
        }
        // The other forms that pg_get_expr reads do not take this one.
        let stored = r#"{"view_query":16390}"#;
        assert_eq!(crate::indexes::index_expression(stored), None);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let rows = vec![vec![Value::from_i64(16391), Value::from_i64(16390)]];
        assert_eq!(
            ViewRules::from_rows(&rows).unwrap().rule_of(16390),
            Some(16391)
        );
        for invalid in [
            vec![vec![Value::from_i64(0), Value::from_i64(16390)]],
            vec![vec![Value::from_i64(16391), Value::Null]],
            vec![vec![Value::from_i64(16391)]],
            vec![
                vec![Value::from_i64(16391), Value::from_i64(16390)],
                vec![Value::from_i64(16392), Value::from_i64(16390)],
            ],
        ] {
            assert!(matches!(
                ViewRules::from_rows(&invalid),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
