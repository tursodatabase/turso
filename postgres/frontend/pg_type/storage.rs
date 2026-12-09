//! Stores user types in pg_type and rebuilds their definitions from catalog rows.

use crate::catalog::{type_oids, user_type_rows, CONBIN, CONSTRAINT_COLUMNS, CONTYPID};
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::schema_state::{change_schema_state, emit_catalog_apply};
use std::sync::Arc;
use turso_core::schema::{type_key::TypeKey, Schema};
use turso_core::{
    ast, CmdContext, CreateType, Insn, LimboError, ProgramBuilder, Result, TypeText, Value,
};
use turso_pg_catalog::PgType;

pub(crate) fn create(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    ty: &CreateType<'_>,
) -> Result<()> {
    let parsed = match (ty.enum_oid_reg, ty.sql) {
        (Some(_), _) => None,
        (None, TypeText::Literal(sql)) => {
            turso_core::dialect::parse_statement(&*ctx.connection.dialect(), sql)?
        }
        _ => unreachable!("an enum has an OID register"),
    };
    let (base, not_null, default, checks) = match &parsed {
        Some(ast::Cmd::Stmt(ast::Stmt::CreateDomain {
            base_type,
            not_null,
            default,
            constraints,
            ..
        })) => (
            Some(base_type.as_str()),
            *not_null,
            default.as_deref(),
            constraints.as_slice(),
        ),
        None => (None, false, None, &[][..]),
        _ => {
            return Err(crate::error::not_supported(
                "storing this kind of PostgreSQL type",
            ))
        }
    };
    let oid = match ty.enum_oid_reg {
        Some(oid) => oid,
        None => crate::oids::emit_allocate_oid(program, ctx)?,
    };
    let array = if ty.enum_oid_reg.is_some() {
        crate::oids::emit_allocate_oid(program, ctx)?
    } else {
        let reg = program.alloc_register();
        program.emit_int(0, reg);
        reg
    };
    let writer = writer(program, ctx)?;
    for (index, values) in user_type_rows(
        ctx.schema,
        ty.name,
        base,
        not_null,
        default,
        ty.enum_oid_reg.is_some(),
        (0, 0),
    )
    .into_iter()
    .enumerate()
    {
        let row = writer.alloc_row(program);
        for (column, value) in values.iter().enumerate().skip(1) {
            if let Some(n) = value.as_int() {
                program.emit_int(n, row.column(column));
            } else if let Some(text) = value.to_text() {
                program.emit_string8(text.to_owned(), row.column(column));
            } else {
                assert!(matches!(value, Value::Null));
            }
        }
        let (rowid, link, column) = if index == 0 {
            (oid, array, 14)
        } else {
            (array, oid, 13)
        };
        program.emit_insn(Insn::Copy {
            src_reg: rowid,
            dst_reg: row.rowid,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: link,
            dst_reg: row.column(column),
            extra_amount: 0,
        });
        writer.insert(program, &row);
    }
    let key = TypeKey::parse(ty.name);
    let ns = crate::namespaces::namespace_oid(key.namespace().unwrap());
    insert_checks(program, ctx, ns, oid, checks)?;
    emit_catalog_apply(
        program,
        TypeChange::Create(ns, key.name().to_string()),
        vec![oid, array],
    );
    Ok(())
}

fn insert_checks(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    ns: i64,
    oid: usize,
    checks: &[ast::DomainConstraint],
) -> Result<()> {
    if checks.is_empty() {
        return Ok(());
    }
    let writer = constraint_writer(program, ctx)?;
    let mut inserted = Vec::with_capacity(checks.len());
    for check in checks {
        let name = check
            .name
            .clone()
            .expect("the translator names each domain check");
        let row = writer.alloc_row_with_oid(program, ctx)?;
        program.emit_string8(name, row.column(1));
        program.emit_int(ns, row.column(2));
        program.emit_string8("c".to_string(), row.column(3));
        for (col, value) in [
            (4, 0),
            (5, 0),
            (6, 1),
            (7, 0),
            (9, 0),
            (10, 0),
            (11, 0),
            (15, 1),
            (16, 0),
            (17, 0),
        ] {
            program.emit_int(value, row.column(col));
        }
        for col in 12..=14 {
            program.emit_string8(" ".into(), row.column(col));
        }
        program.emit_insn(Insn::Copy {
            src_reg: oid,
            dst_reg: row.column(CONTYPID),
            extra_amount: 0,
        });
        program.emit_string8(check.check.to_string(), row.column(CONBIN));
        writer.insert(program, &row);
        inserted.push(row);
    }
    for row in inserted {
        emit_catalog_apply(
            program,
            TypeChange::Check,
            std::iter::once(row.rowid)
                .chain((1..CONSTRAINT_COLUMNS).map(|col| row.column(col)))
                .collect(),
        );
    }
    Ok(())
}

#[derive(Debug)]
enum TypeChange {
    Create(i64, String),
    Drop(i64, String, i64),
    Check,
}

impl turso_core::CatalogApply for TypeChange {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            match self {
                Self::Create(ns, name) => {
                    Arc::make_mut(&mut state.types).insert(
                        (*ns, name.clone()),
                        (integer(values, 0)?, integer(values, 1)?),
                    );
                }
                Self::Drop(ns, name, oid) => {
                    Arc::make_mut(&mut state.types).remove(&(*ns, name.clone()));
                    Arc::make_mut(&mut state.domain_checks)
                        .retain(|_, row| row[CONTYPID].as_int() != Some(*oid));
                }
                Self::Check => {
                    Arc::make_mut(&mut state.domain_checks)
                        .insert(integer(values, 0)?, values.to_vec());
                }
            }
            Ok(())
        })
    }
}

fn constraint_writer(program: &mut ProgramBuilder, ctx: &CmdContext<'_>) -> Result<CatalogWriter> {
    CatalogWriter::open_table(program, ctx.schema, "pg_constraint", 0)?
        .ok_or_else(|| LimboError::Corrupt("missing pg_constraint".into()))
}

pub(crate) fn drop_type(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    name: &str,
) -> Result<()> {
    let writer = writer(program, ctx)?;
    let ty = ctx
        .schema
        .get_type_def_unchecked(name)
        .expect("DROP TYPE resolved its type");
    let (oid, array) = type_oids(ctx.schema, ty.stored_name());
    for oid in [oid, array].into_iter().filter(|oid| *oid != 0) {
        let reg = program.alloc_register();
        program.emit_int(oid, reg);
        let row = writer.seek_row(program, reg, format!("missing pg_type row {oid}"));
        writer.delete(program, &row);
    }
    if ty.enum_identity().is_some() {
        crate::enum_labels::emit_delete_enum_labels(program, ctx.schema, ty.stored_name())?;
    } else {
        let writer = constraint_writer(program, ctx)?;
        for (&constraint, _) in crate::schema_state::schema_state(ctx.schema)
            .unwrap()
            .domain_checks
            .iter()
            .filter(|(_, row)| row[CONTYPID].as_int() == Some(oid))
        {
            let reg = program.alloc_register();
            program.emit_int(constraint, reg);
            let row = writer.seek_row(
                program,
                reg,
                format!("missing pg_constraint row {constraint}"),
            );
            writer.delete(program, &row);
        }
    }
    let key = TypeKey::parse(ty.stored_name());
    emit_catalog_apply(
        program,
        TypeChange::Drop(
            crate::namespaces::namespace_oid(key.namespace().unwrap()),
            key.name().to_string(),
            oid,
        ),
        vec![],
    );
    Ok(())
}

fn writer(program: &mut ProgramBuilder, ctx: &CmdContext<'_>) -> Result<CatalogWriter> {
    CatalogWriter::open(program, ctx.schema, catalog::<PgType>())?
        .ok_or_else(|| LimboError::Corrupt("missing pg_type".to_string()))
}

/// Builds the definitions that core installs before it opens typed indexes.
pub(crate) fn definitions(rows: &turso_core::schema::TypeCatalogRows) -> Result<Vec<String>> {
    use std::collections::BTreeMap;
    use std::fmt::Write;
    let mut labels = BTreeMap::<i64, Vec<(f64, i64, &str)>>::new();
    for (&(_, oid), row) in rows.0.range(("pg_enum", i64::MIN)..=("pg_enum", i64::MAX)) {
        let owner = integer(row, 1)?;
        let order = match row.get(2) {
            Some(Value::Numeric(turso_core::Numeric::Float(order))) => f64::from(*order),
            Some(Value::Numeric(turso_core::Numeric::Integer(order))) => *order as f64,
            _ => return Err(LimboError::Corrupt("invalid pg_enum sort order".into())),
        };
        labels
            .entry(owner)
            .or_default()
            .push((order, oid, text(row, 3)?));
    }

    let mut checks = BTreeMap::<i64, Vec<(&str, &str)>>::new();
    for (_, row) in rows
        .0
        .range(("pg_constraint", i64::MIN)..=("pg_constraint", i64::MAX))
    {
        checks
            .entry(integer(row, CONTYPID)?)
            .or_default()
            .push((text(row, 1)?, text(row, CONBIN)?));
    }
    let mut definitions = Vec::new();
    for (&(_, oid), row) in rows.0.range(("pg_type", i64::MIN)..=("pg_type", i64::MAX)) {
        let name = stored_name(row)?;
        let sql = match text(row, 6)? {
            "b" if integer(row, 13)? != 0 => continue,
            "e" => {
                let mut entries = labels.remove(&oid).unwrap_or_default();
                entries.sort_by(|left, right| left.0.total_cmp(&right.0));
                let mut sql = format!("CREATE TYPE {name} AS ENUM (");
                for (index, (_, id, label)) in entries.iter().enumerate() {
                    if index != 0 {
                        sql.push_str(", ");
                    }
                    write!(sql, "'{}' = {id}", label.replace('\'', "''")).unwrap();
                }
                write!(sql, ") IDENTITY {oid}").unwrap();
                sql
            }
            "d" => {
                let base = integer(row, 25)?;
                let base = if let Some(base) = rows.0.get(&("pg_type", base)) {
                    stored_name(base)?
                } else {
                    let ty = super::built_in_type(base).ok_or_else(|| {
                        LimboError::Corrupt(format!("domain {name} has unknown base type {base}"))
                    })?;
                    turso_pg_parser::translator::map_pg_type(ty.row.typname, &[]).map_or_else(
                        || ty.support.name().to_string(),
                        |mapping| mapping.type_name,
                    )
                };
                let mut sql = format!("CREATE DOMAIN {name} AS {base}");
                if let Some(default) = row.get(30).and_then(Value::to_text) {
                    write!(sql, " DEFAULT {default}").unwrap();
                }
                if integer(row, 24)? != 0 {
                    sql.push_str(" NOT NULL");
                }
                for (name, expr) in checks.remove(&oid).unwrap_or_default() {
                    write!(
                        sql,
                        " CONSTRAINT {} CHECK ({expr})",
                        turso_pg_parser::quote_identifier(name)
                    )
                    .unwrap();
                }
                sql
            }
            kind => {
                return Err(LimboError::Corrupt(format!(
                    "unexpected stored pg_type kind {kind}"
                )))
            }
        };
        definitions.push(sql);
    }
    if !checks.is_empty() {
        return Err(LimboError::Corrupt(
            "domain checks without a domain in pg_type".into(),
        ));
    }
    if !labels.is_empty() {
        return Err(LimboError::Corrupt(
            "pg_enum contains labels without a pg_type row".into(),
        ));
    }
    Ok(definitions)
}

fn stored_name(row: &[Value]) -> Result<String> {
    use turso_core::namespace::{mangle_name, NamespaceId};
    let oid = integer(row, 2)?;
    let id = u32::try_from(oid)
        .ok()
        .filter(|&id| id != 0)
        .ok_or_else(|| LimboError::Corrupt(format!("invalid type namespace {oid}")))?;
    let namespace = NamespaceId::new(id);
    Ok(turso_pg_parser::quote_identifier(&mangle_name(
        namespace,
        text(row, 1)?,
    )))
}

fn integer(row: &[Value], column: usize) -> Result<i64> {
    row.get(column).and_then(Value::as_int).ok_or_else(|| {
        LimboError::Corrupt(format!(
            "expected an integer in type catalog column {column}"
        ))
    })
}

fn text(row: &[Value], column: usize) -> Result<&str> {
    row.get(column).and_then(Value::to_text).ok_or_else(|| {
        LimboError::Corrupt(format!("expected text in type catalog column {column}"))
    })
}
