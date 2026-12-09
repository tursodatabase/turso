//! The pg_type rows used to resolve column declarations in one DDL statement.

use super::{built_in_type, missing_type, CATALOG_TYPES};
use crate::catalog::builtin_schemas;
use crate::namespaces::namespace_oid;
use crate::session::current_schemas;
use std::cell::OnceCell;
use std::sync::Arc;
use turso_core::{Connection, NamespaceId};
use turso_pg_parser::translator::{serial_element, PgTypeMapping};
use turso_pg_parser::ParseError;

#[derive(Debug)]
struct Row {
    oid: i64,
    name: String,
    namespace: i64,
    element: i64,
    array: i64,
}

#[derive(Default)]
pub(crate) struct ColumnTypes(OnceCell<Vec<Row>>);

impl ColumnTypes {
    pub(crate) fn resolve(
        &self,
        conn: &Arc<Connection>,
        schema: Option<&str>,
        name: &str,
        dims: u32,
        params: &[i64],
    ) -> Result<PgTypeMapping, ParseError> {
        if let Some(schema) = schema {
            turso_pg_parser::schema_qualifier(schema)?;
        }
        let serial = schema.is_none().then(|| serial_element(name)).flatten();
        let schemas = match (serial, schema) {
            (Some(_), _) => vec!["pg_catalog".to_owned()],
            (_, Some(schema)) => vec![schema.to_owned()],
            _ => current_schemas(conn, true),
        };
        let lookup = serial.unwrap_or(name);
        if self.0.get().is_none() {
            let rows = Self::read(conn).map_err(|err| {
                let report = crate::error::ErrorReport::from(&err);
                ParseError::sqlstate(report.sqlstate, report.message)
            })?;
            self.0.set(rows).expect("a statement loads pg_type once");
        }
        let rows = self.0.get().unwrap();
        for ns in schemas {
            let user_namespace = conn
                .qualifier(&ns)
                .filter(|q| q.database_id() == turso_core::MAIN_DB_ID)
                .map(|q| q.target.id);
            let ns_oid = builtin_schemas()
                .find(|(_, n)| *n == ns)
                .map(|(oid, _)| i64::from(oid))
                .or_else(|| user_namespace.map(namespace_oid));
            let Some(row) = rows
                .iter()
                .find(|r| Some(r.namespace) == ns_oid && r.name == lookup)
            else {
                if ns_oid.is_some_and(|id| super::pg_catalog_has_type(id as u32, lookup)) {
                    return Err(ParseError::not_supported(format!("type \"{name}\"")));
                }
                continue;
            };
            let element = rows
                .iter()
                .find(|e| e.oid == row.element && e.array == row.oid);
            let dims = dims + u32::from(element.is_some());
            let scalar = element.unwrap_or(row);
            if scalar.namespace == i64::from(crate::procs::PG_CATALOG) {
                let ty =
                    built_in_type(scalar.oid).expect("each visible builtin has an implementation");
                if dims > 0
                    && !ty.support.is_pseudo()
                    && (scalar.array == 0 || !super::has_array_form(scalar.oid))
                {
                    return Err(ParseError::not_supported(format!("type \"{name}[]\"")));
                }
                return Ok(PgTypeMapping::builtin(
                    ty.row.oid,
                    &scalar.name,
                    dims,
                    params,
                ));
            }
            if dims > 0 && scalar.array == 0 {
                return Err(ParseError::not_supported(format!("type \"{name}[]\"")));
            }
            let namespace = user_namespace.expect("a stored type belongs to a user namespace");
            let key = turso_core::namespace::mangle_name(namespace, &scalar.name);
            return Ok(PgTypeMapping::array(key, dims));
        }
        let written = schema.map_or_else(|| name.to_string(), |ns| format!("{ns}.{name}"));
        let (code, message) = missing_type(conn, schema, &written);
        Err(ParseError::sqlstate(code, message))
    }

    fn read(conn: &Arc<Connection>) -> turso_core::Result<Vec<Row>> {
        if conn
            .current_schema()
            .get_btree_table(NamespaceId::ROOT, "pg_type")
            .is_none()
        {
            return Ok(CATALOG_TYPES
                .iter()
                .map(|ty| Row {
                    oid: ty.oid.into(),
                    name: ty.typname.into(),
                    namespace: ty.typnamespace.into(),
                    element: ty.typelem.into(),
                    array: ty.typarray.into(),
                })
                .collect());
        }
        // The root statement sees the overlay, including this transaction's type DDL.
        let mut stmt = conn.prepare_sqlite(
            "SELECT oid, typname, typnamespace, typelem, typarray FROM main.pg_type",
        )?;
        let mut rows = Vec::new();
        stmt.run_with_row_callback(|row| {
            rows.push(Row {
                oid: row.get(0)?,
                name: row.get(1)?,
                namespace: row.get(2)?,
                element: row.get(3)?,
                array: row.get(4)?,
            });
            Ok(())
        })?;
        Ok(rows)
    }
}
