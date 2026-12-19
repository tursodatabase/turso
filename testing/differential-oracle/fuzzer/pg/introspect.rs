//! Schema introspection through the PostgreSQL catalogs.
//!
//! The fuzzer reads the same catalog queries on both engines, compares the
//! results, and builds the generator's [`sql_gen::Schema`] from PostgreSQL's
//! answer. Only queries that tursopg answers like PostgreSQL are used:
//!
//! - `pg_class` + `pg_namespace` for the tables.
//! - `pg_attribute` with `format_type` and `pg_get_expr` on `pg_attrdef` for
//!   the columns, their types, NOT NULL and defaults.
//! - `pg_index` with `indkey::text` for every index, also the ones that back
//!   PRIMARY KEY and UNIQUE constraints.
//! - `pg_constraint` with `conkey::text`, `confkey::text`, `confupdtype`,
//!   `confdeltype` and `condeferred` for the foreign keys.
//!
//! tursopg does not have `information_schema.table_constraints`,
//! `key_column_usage` or `referential_constraints`. It stores
//! `pg_constraint.conkey` and `confkey` as space-separated text (`2 3`)
//! where PostgreSQL has an `int2[]` (`{2,3}`), so subscripts, `unnest` and
//! `array_to_string` do not work on them. And after `ALTER TABLE ... DROP
//! COLUMN` it renumbers `attnum`, where PostgreSQL keeps the gap. So the key
//! lists are read as text and turned into column names with each engine's
//! own `attnum` values before the comparison.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use sql_gen::{
    AvoidedGaps, ColumnDef, DataType, FkAction, ForeignKey, Index, KnownGap, Schema, Table,
};

use super::engine::{Engine, Row};

/// The schemas that the PostgreSQL mode uses. `public` is the default; the
/// others are the extra schemas of the generator's [`Schema`].
pub(super) const SCHEMAS: [&str; 3] = ["public", "auth", "billing"];

/// The default schema, which [`sql_gen::Table::database`] writes as `None`.
pub(super) const DEFAULT_SCHEMA: &str = "public";

/// One engine's catalog, sorted by names so that it does not depend on the
/// collation of either engine.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Catalog {
    pub(super) tables: Vec<CatalogTable>,
    indexes: Vec<CatalogIndex>,
    pub(super) foreign_keys: Vec<CatalogForeignKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CatalogTable {
    pub(super) schema: String,
    pub(super) name: String,
    /// The columns in table order.
    pub(super) columns: Vec<CatalogColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CatalogColumn {
    pub(super) name: String,
    /// The type as `format_type` prints it, e.g. `character varying(16)`.
    type_name: String,
    not_null: bool,
    /// The default expression as `pg_get_expr` prints it.
    default: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CatalogIndex {
    schema: String,
    table: String,
    name: String,
    unique: bool,
    primary: bool,
    partial: bool,
    /// The index belongs to a PRIMARY KEY or UNIQUE constraint.
    backs_constraint: bool,
    /// The key columns in key order. `None` is an expression.
    columns: Vec<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CatalogForeignKey {
    schema: String,
    table: String,
    name: String,
    columns: Vec<String>,
    parent_schema: String,
    parent_table: String,
    parent_columns: Vec<String>,
    on_update: FkAction,
    on_delete: FkAction,
    /// `pg_constraint.condeferred`: DEFERRABLE INITIALLY DEFERRED.
    deferred: bool,
}

impl Catalog {
    /// The declared type of every column, as the generator writes the
    /// qualified table name (`schema.table`, or `table` in the default
    /// schema) and the type name (`varchar(8)` for `character varying(8)`).
    pub(super) fn column_type_names(&self) -> impl Iterator<Item = (String, &str, String)> + '_ {
        self.tables.iter().flat_map(|table| {
            let key = match database_of(&table.schema) {
                Some(schema) => format!("{schema}.{}", table.name),
                None => table.name.clone(),
            };
            table.columns.iter().map(move |column| {
                let type_name = match column.type_name.strip_prefix("character varying") {
                    Some(length) => format!("varchar{length}"),
                    None => column.type_name.clone(),
                };
                (key.clone(), column.name.as_str(), type_name)
            })
        })
    }
}

impl CatalogTable {
    /// The schema-qualified, quoted name to use in SQL.
    pub(super) fn sql_name(&self) -> String {
        qualified_sql_name(&self.schema, &self.name)
    }
}

impl CatalogForeignKey {
    /// A label for messages, e.g. `billing.seats(org, code) -> auth.tenants(org, code)`.
    pub(super) fn label(&self) -> String {
        format!(
            "{}.{} {} ({}) -> {}.{}({})",
            self.schema,
            self.table,
            self.name,
            self.columns.join(", "),
            self.parent_schema,
            self.parent_table,
            self.parent_columns.join(", ")
        )
    }

    /// A query that counts the child rows whose key has no NULL and no
    /// parent row. PostgreSQL's default MATCH SIMPLE does not check a key
    /// with a NULL.
    pub(super) fn orphan_count_query(&self) -> String {
        let join = self
            .columns
            .iter()
            .zip(&self.parent_columns)
            .map(|(child, parent)| format!("c.{} = p.{}", quote(child), quote(parent)))
            .collect::<Vec<_>>()
            .join(" AND ");
        let not_null = self
            .columns
            .iter()
            .map(|child| format!("c.{} IS NOT NULL", quote(child)))
            .collect::<Vec<_>>()
            .join(" AND ");
        format!(
            "SELECT count(*) FROM {} c LEFT JOIN {} p ON {join} WHERE {not_null} AND p.{} IS NULL",
            qualified_sql_name(&self.schema, &self.table),
            qualified_sql_name(&self.parent_schema, &self.parent_table),
            quote(&self.parent_columns[0]),
        )
    }
}

/// A quoted identifier.
pub(super) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn qualified_sql_name(schema: &str, name: &str) -> String {
    format!("{}.{}", quote(schema), quote(name))
}

fn schema_list() -> String {
    SCHEMAS
        .iter()
        .map(|schema| format!("'{schema}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Read the catalog of one engine. `avoided` are the known gaps that the
/// reading works around.
pub(super) fn read_catalog(engine: &mut dyn Engine, avoided: &AvoidedGaps) -> Result<Catalog> {
    let schemas = schema_list();
    let name = engine.name();

    let mut tables: BTreeMap<(String, String), CatalogTable> = BTreeMap::new();
    for row in engine.query(&format!(
        "SELECT n.nspname, c.relname FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind = 'r' AND n.nspname IN ({schemas})"
    ))? {
        let [schema, table] = fields::<2>(&row, name)?;
        tables.insert(
            (schema.clone(), table.clone()),
            CatalogTable {
                schema,
                name: table,
                columns: Vec::new(),
            },
        );
    }

    // attnum -> column name, per table. Each engine numbers its own columns.
    let mut attnums: BTreeMap<(String, String), BTreeMap<i64, String>> = BTreeMap::new();
    let mut column_rows = Vec::new();
    for row in engine.query(&format!(
        "SELECT n.nspname, c.relname, a.attnum, a.attname, \
         format_type(a.atttypid, a.atttypmod), a.attnotnull, pg_get_expr(d.adbin, d.adrelid) \
         FROM pg_attribute a \
         JOIN pg_class c ON c.oid = a.attrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         WHERE c.relkind = 'r' AND n.nspname IN ({schemas}) \
         AND a.attnum > 0 AND NOT a.attisdropped"
    ))? {
        let default = row.get(6).cloned().flatten();
        let [schema, table, attnum, column, type_name, not_null] = fields::<6>(&row, name)?;
        let attnum = parse_number(&attnum, name)?;
        attnums
            .entry((schema.clone(), table.clone()))
            .or_default()
            .insert(attnum, column.clone());
        column_rows.push((
            schema,
            table,
            attnum,
            CatalogColumn {
                name: column,
                type_name,
                not_null: parse_bool(&not_null, name)?,
                default,
            },
        ));
    }
    column_rows.sort_by(|a, b| (&a.0, &a.1, a.2).cmp(&(&b.0, &b.1, b.2)));
    for (schema, table, _, column) in column_rows {
        tables
            .get_mut(&(schema.clone(), table.clone()))
            .with_context(|| format!("{name}: column of the unknown table {schema}.{table}"))?
            .columns
            .push(column);
    }

    let column_name = |schema: &str, table: &str, attnum: i64| -> Result<String> {
        attnums
            .get(&(schema.to_string(), table.to_string()))
            .and_then(|columns| columns.get(&attnum))
            .cloned()
            .with_context(|| format!("{name}: {schema}.{table} has no column {attnum}"))
    };

    let mut indexes = Vec::new();
    for row in engine.query(&format!(
        "SELECT n.nspname, c.relname, ic.relname, i.indisunique, i.indisprimary, \
         i.indpred IS NOT NULL, \
         EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conrelid = i.indrelid \
         AND con.conname = ic.relname AND con.contype IN ('p', 'u')), \
         i.indkey::text \
         FROM pg_index i \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         JOIN pg_class c ON c.oid = i.indrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname IN ({schemas})"
    ))? {
        let [
            schema,
            table,
            index,
            unique,
            primary,
            partial,
            backs_constraint,
            key,
        ] = fields::<8>(&row, name)?;
        let columns = parse_key_list(&key, name)?
            .into_iter()
            .map(|attnum| match attnum {
                // indkey has 0 for an expression.
                0 => Ok(None),
                attnum => column_name(&schema, &table, attnum).map(Some),
            })
            .collect::<Result<Vec<_>>>()?;
        indexes.push(CatalogIndex {
            unique: parse_bool(&unique, name)?,
            primary: parse_bool(&primary, name)?,
            partial: parse_bool(&partial, name)?,
            backs_constraint: parse_bool(&backs_constraint, name)?,
            schema,
            table,
            name: index,
            columns,
        });
    }
    indexes.sort_by(|a, b| (&a.schema, &a.table, &a.name).cmp(&(&b.schema, &b.table, &b.name)));

    let mut foreign_keys = Vec::new();
    for row in engine.query(&format!(
        "SELECT n.nspname, c.relname, con.conname, con.conkey::text, \
         fn.nspname, fc.relname, con.confkey::text, con.confupdtype, con.confdeltype, \
         con.condeferred \
         FROM pg_constraint con \
         JOIN pg_class c ON c.oid = con.conrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_class fc ON fc.oid = con.confrelid \
         JOIN pg_namespace fn ON fn.oid = fc.relnamespace \
         WHERE con.contype = 'f' AND n.nspname IN ({schemas})"
    ))? {
        let [
            schema,
            table,
            constraint,
            key,
            parent_schema,
            parent_table,
            parent_key,
            on_update,
            on_delete,
            deferred,
        ] = fields::<10>(&row, name)?;
        let columns = parse_key_list(&key, name)?
            .into_iter()
            .map(|attnum| column_name(&schema, &table, attnum))
            .collect::<Result<Vec<_>>>()?;
        let mut parent_columns = parse_key_list(&parent_key, name)?
            .into_iter()
            .map(|attnum| column_name(&parent_schema, &parent_table, attnum))
            .collect::<Result<Vec<_>>>()?;
        // For `REFERENCES parent` without a column list, tursopg leaves
        // `confkey` empty (a known gap). Read the parent's primary key
        // instead, so that the comparison checks what the key does.
        if parent_columns.is_empty() && avoided.contains(KnownGap::TursopgLeavesConfkeyEmpty) {
            parent_columns = indexes
                .iter()
                .find(|index| {
                    index.primary && index.schema == parent_schema && index.table == parent_table
                })
                .map(|index| index.columns.iter().flatten().cloned().collect())
                .unwrap_or_default();
        }
        foreign_keys.push(CatalogForeignKey {
            on_update: parse_fk_action(&on_update, name)?,
            on_delete: parse_fk_action(&on_delete, name)?,
            deferred: parse_bool(&deferred, name)?,
            schema,
            table,
            name: constraint,
            columns,
            parent_schema,
            parent_table,
            parent_columns,
        });
    }
    foreign_keys
        .sort_by(|a, b| (&a.schema, &a.table, &a.name).cmp(&(&b.schema, &b.table, &b.name)));

    Ok(Catalog {
        tables: tables.into_values().collect(),
        indexes,
        foreign_keys,
    })
}

/// The first `N` fields of a catalog row, none of them NULL.
fn fields<const N: usize>(row: &Row, engine: &str) -> Result<[String; N]> {
    let values: Vec<String> = row
        .iter()
        .take(N)
        .cloned()
        .collect::<Option<Vec<_>>>()
        .with_context(|| format!("{engine}: unexpected NULL in catalog row {row:?}"))?;
    values
        .try_into()
        .map_err(|_| anyhow::anyhow!("{engine}: catalog row {row:?} has fewer than {N} fields"))
}

fn parse_number(text: &str, engine: &str) -> Result<i64> {
    text.parse()
        .with_context(|| format!("{engine}: `{text}` is not a number"))
}

fn parse_bool(text: &str, engine: &str) -> Result<bool> {
    match text {
        "t" => Ok(true),
        "f" => Ok(false),
        other => bail!("{engine}: `{other}` is not a boolean"),
    }
}

/// Parse a column number list: `{2,3}` (PostgreSQL `int2[]`) or `2 3`
/// (`int2vector`, and tursopg's `conkey`).
fn parse_key_list(text: &str, engine: &str) -> Result<Vec<i64>> {
    text.trim_start_matches('{')
        .trim_end_matches('}')
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|part| !part.is_empty())
        .map(|part| parse_number(part, engine))
        .collect()
}

fn parse_fk_action(code: &str, engine: &str) -> Result<FkAction> {
    match code {
        "a" => Ok(FkAction::NoAction),
        "r" => Ok(FkAction::Restrict),
        "c" => Ok(FkAction::Cascade),
        "n" => Ok(FkAction::SetNull),
        "d" => Ok(FkAction::SetDefault),
        other => bail!("{engine}: `{other}` is not a foreign key action"),
    }
}

/// Compare the catalogs of the two engines. Returns a description of every
/// part that differs, or `None` when they are equal. For each gap in
/// `avoided`, the comparison accepts the difference that the gap makes:
///
/// - [`KnownGap::TursopgPrintsDefaultsDifferently`]: column defaults are not
///   compared. What a default does shows in the rows that the table
///   comparison checks.
/// - [`KnownGap::TursopgKeepsLongIdentifiers`]: foreign keys, and the
///   indexes of PRIMARY KEY and UNIQUE constraints, are matched by their
///   columns, not by name. PostgreSQL makes up their names and cuts them at
///   63 bytes, and the generator never uses these names.
pub(super) fn compare_catalogs(
    postgres: &Catalog,
    turso: &Catalog,
    avoided: &AvoidedGaps,
) -> Option<String> {
    let ignore_defaults = avoided.contains(KnownGap::TursopgPrintsDefaultsDifferently);
    let match_by_columns = avoided.contains(KnownGap::TursopgKeepsLongIdentifiers);
    let comparable_tables = |catalog: &Catalog| -> Vec<CatalogTable> {
        catalog
            .tables
            .iter()
            .map(|table| CatalogTable {
                columns: table
                    .columns
                    .iter()
                    .map(|column| CatalogColumn {
                        default: column.default.clone().filter(|_| !ignore_defaults),
                        ..column.clone()
                    })
                    .collect(),
                ..table.clone()
            })
            .collect()
    };
    let mut differences = Vec::new();
    diff_items(
        "table",
        &comparable_tables(postgres),
        &comparable_tables(turso),
        |table| format!("{}.{}", table.schema, table.name),
        &mut differences,
    );
    let matched_by_columns = |index: &CatalogIndex| match_by_columns && index.backs_constraint;
    let comparable_indexes = |catalog: &Catalog| -> Vec<CatalogIndex> {
        catalog
            .indexes
            .iter()
            .map(|index| CatalogIndex {
                name: if matched_by_columns(index) {
                    String::new()
                } else {
                    index.name.clone()
                },
                ..index.clone()
            })
            .collect()
    };
    diff_items(
        "index",
        &comparable_indexes(postgres),
        &comparable_indexes(turso),
        |index| {
            if matched_by_columns(index) {
                format!("{}.{} {:?}", index.schema, index.table, index.columns)
            } else {
                format!("{}.{}", index.schema, index.name)
            }
        },
        &mut differences,
    );
    let comparable_foreign_keys = |catalog: &Catalog| -> Vec<CatalogForeignKey> {
        catalog
            .foreign_keys
            .iter()
            .map(|fk| CatalogForeignKey {
                name: if match_by_columns {
                    String::new()
                } else {
                    fk.name.clone()
                },
                ..fk.clone()
            })
            .collect()
    };
    diff_items(
        "foreign key",
        &comparable_foreign_keys(postgres),
        &comparable_foreign_keys(turso),
        |fk| {
            if match_by_columns {
                format!("{}.{} {:?}", fk.schema, fk.table, fk.columns)
            } else {
                format!("{}.{} {}", fk.schema, fk.table, fk.name)
            }
        },
        &mut differences,
    );
    (!differences.is_empty()).then(|| differences.join("\n"))
}

/// Report the items that are only on one side, or that have the same key
/// and different contents.
fn diff_items<T: PartialEq + std::fmt::Debug>(
    kind: &str,
    postgres: &[T],
    turso: &[T],
    key: impl Fn(&T) -> String,
    differences: &mut Vec<String>,
) {
    let postgres_by_key: BTreeMap<String, &T> = postgres.iter().map(|i| (key(i), i)).collect();
    let turso_by_key: BTreeMap<String, &T> = turso.iter().map(|i| (key(i), i)).collect();
    for (name, postgres_item) in &postgres_by_key {
        match turso_by_key.get(name) {
            None => differences.push(format!("{kind} {name} is missing in tursopg")),
            Some(turso_item) if turso_item != postgres_item => differences.push(format!(
                "{kind} {name} differs:\n  postgres: {postgres_item:?}\n  tursopg:  {turso_item:?}"
            )),
            Some(_) => {}
        }
    }
    for name in turso_by_key.keys() {
        if !postgres_by_key.contains_key(name) {
            differences.push(format!("{kind} {name} is only in tursopg"));
        }
    }
}

/// Build the generator's schema from a catalog.
pub(super) fn catalog_to_schema(catalog: &Catalog) -> Result<Schema> {
    let mut schema = Schema {
        attached_databases: SCHEMAS
            .iter()
            .filter(|schema| **schema != DEFAULT_SCHEMA)
            .map(|schema| schema.to_string())
            .collect(),
        ..Schema::default()
    };
    for table in &catalog.tables {
        let table_indexes: Vec<&CatalogIndex> = catalog
            .indexes
            .iter()
            .filter(|index| index.schema == table.schema && index.table == table.name)
            .collect();
        let primary_key: Vec<&str> = table_indexes
            .iter()
            .find(|index| index.primary)
            .map(|index| index.columns.iter().flatten().map(String::as_str).collect())
            .unwrap_or_default();
        let single_column_unique = |column: &str| {
            table_indexes.iter().any(|index| {
                index.unique
                    && !index.partial
                    && matches!(index.columns.as_slice(), [Some(only)] if only == column)
            })
        };

        let mut columns = Vec::with_capacity(table.columns.len());
        for column in &table.columns {
            let mut def = ColumnDef::new(&column.name, data_type_of(&column.type_name)?)
                .declared_type(&column.type_name);
            if column.not_null {
                def = def.not_null();
            }
            if primary_key.contains(&column.name.as_str()) {
                def = def.primary_key();
            }
            if single_column_unique(&column.name) {
                def = def.unique();
            }
            if let Some(default) = &column.default {
                def = def.default_value(default);
            }
            columns.push(def);
        }

        let mut generator_table = Table::new(&table.name, columns);
        generator_table.database = database_of(&table.schema);
        // The primary key first, then the UNIQUE constraints by name.
        let mut constraint_keys: Vec<&CatalogIndex> = table_indexes
            .iter()
            .copied()
            .filter(|index| index.backs_constraint && !index.partial)
            .collect();
        constraint_keys.sort_by_key(|index| !index.primary);
        generator_table.unique_keys = constraint_keys
            .iter()
            .filter_map(|index| index.columns.iter().cloned().collect::<Option<Vec<_>>>())
            .collect();
        generator_table.foreign_keys = catalog
            .foreign_keys
            .iter()
            .filter(|fk| fk.schema == table.schema && fk.table == table.name)
            .map(|fk| ForeignKey {
                columns: fk.columns.clone(),
                parent_database: database_of(&fk.parent_schema),
                parent_table: fk.parent_table.clone(),
                parent_columns: fk.parent_columns.clone(),
                on_delete: fk.on_delete,
                on_update: fk.on_update,
                deferred: fk.deferred,
            })
            .collect();
        schema.tables.push(generator_table);

        // Indexes of constraints are part of the table: DROP INDEX on them
        // fails, so the generator does not see them as indexes.
        for index in table_indexes.iter().filter(|index| !index.backs_constraint) {
            let mut generator_index = Index::new(
                &index.name,
                &index.table,
                index.columns.iter().flatten().cloned().collect(),
            );
            if index.unique {
                generator_index = generator_index.unique();
            }
            generator_index.database = database_of(&index.schema);
            schema.indexes.push(generator_index);
        }
    }
    Ok(schema)
}

/// The [`Table::database`] value of a PostgreSQL schema.
fn database_of(schema: &str) -> Option<String> {
    (schema != DEFAULT_SCHEMA).then(|| schema.to_string())
}

/// The generator type of a column type as `format_type` prints it.
fn data_type_of(type_name: &str) -> Result<DataType> {
    if let Some(element) = type_name.strip_suffix("[]") {
        return match data_type_of(element)? {
            DataType::Integer => Ok(DataType::IntegerArray),
            DataType::Real => Ok(DataType::RealArray),
            DataType::Text => Ok(DataType::TextArray),
            other => bail!("the generator has no array type of {other:?} for `{type_name}`"),
        };
    }
    // Drop a type modifier such as `(16)` or `(10,2)`.
    let base = type_name.split('(').next().unwrap_or(type_name).trim();
    Ok(match base {
        "smallint" | "integer" | "bigint" => DataType::Integer,
        "real" | "double precision" => DataType::Real,
        "numeric" => DataType::Numeric,
        "text" | "character varying" | "character" => DataType::Text,
        "boolean" => DataType::Boolean,
        "bytea" => DataType::Blob,
        other => bail!("the generator has no type for the column type `{other}`"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, type_name: &str, not_null: bool) -> CatalogColumn {
        CatalogColumn {
            name: name.to_string(),
            type_name: type_name.to_string(),
            not_null,
            default: None,
        }
    }

    fn index(table: &str, name: &str, columns: &[&str]) -> CatalogIndex {
        CatalogIndex {
            schema: "auth".to_string(),
            table: table.to_string(),
            name: name.to_string(),
            unique: true,
            primary: false,
            partial: false,
            backs_constraint: true,
            columns: columns.iter().map(|c| Some(c.to_string())).collect(),
        }
    }

    fn sample_catalog() -> Catalog {
        Catalog {
            tables: vec![
                CatalogTable {
                    schema: "auth".to_string(),
                    name: "tenants".to_string(),
                    columns: vec![
                        column("org", "integer", true),
                        column("code", "character varying(16)", true),
                        column("active", "boolean", false),
                    ],
                },
                CatalogTable {
                    schema: "public".to_string(),
                    name: "seats".to_string(),
                    columns: vec![
                        column("id", "bigint", true),
                        column("org", "integer", false),
                        column("code", "text", false),
                    ],
                },
            ],
            indexes: vec![
                CatalogIndex {
                    primary: true,
                    ..index("tenants", "tenants_pkey", &["org", "code"])
                },
                index("tenants", "tenants_active_key", &["active"]),
                CatalogIndex {
                    schema: "public".to_string(),
                    primary: true,
                    ..index("seats", "seats_pkey", &["id"])
                },
                CatalogIndex {
                    schema: "public".to_string(),
                    unique: false,
                    backs_constraint: false,
                    ..index("seats", "seats_org", &["org"])
                },
            ],
            foreign_keys: vec![CatalogForeignKey {
                schema: "public".to_string(),
                table: "seats".to_string(),
                name: "seats_org_code_fkey".to_string(),
                columns: vec!["org".to_string(), "code".to_string()],
                parent_schema: "auth".to_string(),
                parent_table: "tenants".to_string(),
                parent_columns: vec!["org".to_string(), "code".to_string()],
                on_update: FkAction::Cascade,
                on_delete: FkAction::Restrict,
                deferred: false,
            }],
        }
    }

    #[test]
    fn catalog_becomes_a_generator_schema() {
        let schema = catalog_to_schema(&sample_catalog()).unwrap();
        assert_eq!(schema.attached_databases, vec!["auth", "billing"]);

        let tenants = &schema.tables[0];
        assert_eq!(tenants.database.as_deref(), Some("auth"));
        assert_eq!(tenants.columns[0].data_type, DataType::Integer);
        assert_eq!(tenants.columns[1].data_type, DataType::Text);
        assert_eq!(tenants.columns[2].data_type, DataType::Boolean);
        assert!(tenants.columns[0].primary_key && tenants.columns[1].primary_key);
        assert!(tenants.columns[2].unique && tenants.columns[2].nullable);
        assert_eq!(
            tenants.unique_keys,
            vec![
                vec!["org".to_string(), "code".to_string()],
                vec!["active".to_string()]
            ]
        );

        let seats = &schema.tables[1];
        assert_eq!(seats.database, None);
        assert_eq!(seats.foreign_keys.len(), 1);
        let fk = &seats.foreign_keys[0];
        assert_eq!(fk.parent_database.as_deref(), Some("auth"));
        assert_eq!(fk.parent_table, "tenants");
        assert_eq!(
            (fk.on_update, fk.on_delete),
            (FkAction::Cascade, FkAction::Restrict)
        );

        // Only the index that does not back a constraint is a schema index.
        assert_eq!(schema.indexes.len(), 1);
        assert_eq!(schema.indexes[0].name, "seats_org");
        assert_eq!(schema.indexes[0].database, None);
    }

    #[test]
    fn equal_catalogs_compare_equal_and_differences_are_found() {
        let avoided = AvoidedGaps::all();
        let postgres = sample_catalog();
        assert_eq!(
            compare_catalogs(&postgres, &postgres.clone(), &avoided),
            None
        );

        let mut turso = postgres.clone();
        turso.foreign_keys[0].on_delete = FkAction::NoAction;
        assert!(compare_catalogs(&postgres, &turso, &avoided).is_some());

        let mut turso = postgres.clone();
        turso.tables.pop();
        assert!(compare_catalogs(&postgres, &turso, &avoided).is_some());
    }

    #[test]
    fn default_text_is_ignored_only_while_its_gap_is_avoided() {
        let mut postgres = sample_catalog();
        postgres.tables[0].columns[2].default = Some("NULL::boolean".to_string());
        let mut turso = postgres.clone();
        turso.tables[0].columns[2].default = Some("NULL".to_string());
        assert_eq!(
            compare_catalogs(&postgres, &turso, &AvoidedGaps::all()),
            None
        );
        assert!(compare_catalogs(&postgres, &turso, &AvoidedGaps::none()).is_some());
    }

    #[test]
    fn constraint_names_are_ignored_only_while_their_gap_is_avoided() {
        let postgres = sample_catalog();
        let mut renamed_index = postgres.clone();
        renamed_index.indexes[0].name = "tenants_pkey_not_cut_at_63_bytes".to_string();
        let mut renamed_foreign_key = postgres.clone();
        renamed_foreign_key.foreign_keys[0].name = "seats_org_code_fkey_uncut".to_string();
        for turso in [renamed_index, renamed_foreign_key] {
            assert_eq!(
                compare_catalogs(&postgres, &turso, &AvoidedGaps::all()),
                None
            );
            assert!(compare_catalogs(&postgres, &turso, &AvoidedGaps::none()).is_some());
        }
    }

    #[test]
    fn unknown_column_types_are_rejected() {
        let mut catalog = sample_catalog();
        catalog.tables[0].columns[0].type_name = "timestamp with time zone".to_string();
        assert!(catalog_to_schema(&catalog).is_err());
    }
}
