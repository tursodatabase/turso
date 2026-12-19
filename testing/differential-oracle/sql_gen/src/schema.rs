//! Schema types for defining database structure.

use std::collections::HashSet;
use std::fmt;

use crate::ast::{TriggerEventKind, TriggerTiming};

/// Whether `name` is an identifier that SQL can name without quotes: a
/// letter or `_`, then letters, digits and `_`.
pub fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(is_identifier_char)
}

/// Whether `c` can be a part of an identifier without quotes.
fn is_identifier_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// SQL data types supported by the generator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum DataType {
    Integer,
    Real,
    Text,
    Blob,
    Null,
    /// NUMERIC affinity: declared as NUMERIC, or as another type name that
    /// SQLite gives NUMERIC affinity, such as DECIMAL(10,2) or BOOLEAN.
    Numeric,
    /// No declared type, so the column stores every value as it is given.
    /// In a STRICT table it is declared ANY.
    Any,
    /// PostgreSQL `boolean`. Only the PostgreSQL dialect generates it.
    Boolean,
    IntegerArray,
    RealArray,
    TextArray,
}

impl DataType {
    /// Returns true if this is an array type.
    pub(crate) fn is_array(&self) -> bool {
        matches!(
            self,
            DataType::IntegerArray | DataType::RealArray | DataType::TextArray
        )
    }

    /// Returns the element type for array types, or None for scalars.
    pub(crate) fn array_element_type(&self) -> Option<DataType> {
        match self {
            DataType::IntegerArray => Some(DataType::Integer),
            DataType::RealArray => Some(DataType::Real),
            DataType::TextArray => Some(DataType::Text),
            _ => None,
        }
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Integer => write!(f, "INTEGER"),
            DataType::Real => write!(f, "REAL"),
            DataType::Text => write!(f, "TEXT"),
            DataType::Blob => write!(f, "BLOB"),
            DataType::Null => write!(f, "NULL"),
            DataType::Numeric => write!(f, "NUMERIC"),
            DataType::Any => Ok(()),
            DataType::Boolean => write!(f, "BOOLEAN"),
            DataType::IntegerArray => write!(f, "INTEGER[]"),
            DataType::RealArray => write!(f, "REAL[]"),
            DataType::TextArray => write!(f, "TEXT[]"),
        }
    }
}

/// A column definition for table schemas.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    /// The type as the engine reports it: the declared type in SQLite
    /// (`DECIMAL(10,2)`), `format_type` in PostgreSQL (`character
    /// varying(8)`). `None` when the schema was not read from an engine or
    /// SQLite reports no declared type.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub(crate) declared_type: Option<String>,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<String>,
}

impl ColumnDef {
    /// Create a new column definition with default settings (nullable, not primary key).
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            declared_type: None,
            nullable: true,
            primary_key: false,
            unique: false,
            default: None,
        }
    }

    /// Set the type that the engine reports for the column.
    pub fn declared_type(mut self, declared_type: impl Into<String>) -> Self {
        self.declared_type = Some(declared_type.into());
        self
    }

    /// Mark the column as NOT NULL.
    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    /// Mark the column as PRIMARY KEY (implies NOT NULL).
    pub fn primary_key(mut self) -> Self {
        self.primary_key = true;
        self.nullable = false;
        self
    }

    /// Mark the column as UNIQUE.
    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    /// Set a default value for the column.
    pub fn default_value(mut self, value: impl Into<String>) -> Self {
        self.default = Some(value.into());
        self
    }
}

impl fmt::Display for ColumnDef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)?;

        if self.primary_key {
            write!(f, " PRIMARY KEY")?;
        }

        if !self.nullable && !self.primary_key {
            write!(f, " NOT NULL")?;
        }

        if self.unique && !self.primary_key {
            write!(f, " UNIQUE")?;
        }

        if let Some(default) = &self.default {
            write!(f, " DEFAULT {default}")?;
        }

        Ok(())
    }
}

/// What a foreign key does to the child rows when their parent key is deleted
/// or updated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum FkAction {
    NoAction,
    Restrict,
    SetNull,
    SetDefault,
    Cascade,
}

impl fmt::Display for FkAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            FkAction::NoAction => "NO ACTION",
            FkAction::Restrict => "RESTRICT",
            FkAction::SetNull => "SET NULL",
            FkAction::SetDefault => "SET DEFAULT",
            FkAction::Cascade => "CASCADE",
        })
    }
}

/// A foreign key of a table, as the engines report it after introspection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct ForeignKey {
    /// Child columns, in key order.
    pub columns: Vec<String>,
    /// Database (SQLite) or schema (PostgreSQL) of the parent table, with
    /// the same convention as `Table::database`: `None` means the main
    /// database (SQLite) or the `public` schema (PostgreSQL). SQLite requires
    /// the parent to be in the child's database, so in SQLite this is always
    /// the child's database. PostgreSQL allows a parent in another schema.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub parent_database: Option<String>,
    /// Unqualified name of the parent table.
    pub parent_table: String,
    /// Parent key columns, in key order, matched one to one with `columns`.
    /// Empty when the foreign key names no parent columns and so references
    /// the parent's primary key: SQLite reports no parent column then.
    pub parent_columns: Vec<String>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
    /// `DEFERRABLE INITIALLY DEFERRED`: the key is checked at COMMIT. SQLite
    /// introspection reads it from the stored CREATE TABLE, because `PRAGMA
    /// foreign_key_list` does not report it.
    pub deferred: bool,
}

/// A table schema definition.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Table {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    /// The database this table belongs to: "temp" or "aux" in SQLite, a
    /// schema such as "auth" in PostgreSQL. `None` means the main database
    /// (SQLite) or the `public` schema (PostgreSQL).
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub database: Option<String>,
    pub strict: bool,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Vec::is_empty"))]
    pub foreign_keys: Vec<ForeignKey>,
    /// Every column list that the table keeps unique through a PRIMARY KEY
    /// or UNIQUE constraint, single or composite, with the columns in key
    /// order. Indexes made by CREATE UNIQUE INDEX are not here: they are in
    /// `Schema::indexes`. Partial and expression keys are not here, because
    /// a foreign key cannot reference them.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Vec::is_empty"))]
    pub unique_keys: Vec<Vec<String>>,
}

impl Table {
    pub fn new(name: impl Into<String>, columns: Vec<ColumnDef>) -> Self {
        Self {
            name: name.into(),
            columns,
            database: None,
            foreign_keys: Vec::new(),
            unique_keys: Vec::new(),
            strict: false,
        }
    }

    pub fn new_strict(name: impl Into<String>, columns: Vec<ColumnDef>) -> Self {
        Self {
            name: name.into(),
            columns,
            database: None,
            foreign_keys: Vec::new(),
            unique_keys: Vec::new(),
            strict: true,
        }
    }

    /// Returns the qualified table name (e.g. "aux.t1" or just "t1").
    pub fn qualified_name(&self) -> String {
        match &self.database {
            Some(db) => format!("{}.{}", db, self.name),
            None => self.name.clone(),
        }
    }

    /// Returns the unqualified table name.
    pub(crate) fn unqualified_name(&self) -> &str {
        &self.name
    }

    /// Set the database this table belongs to.
    pub fn in_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Add a foreign key.
    pub fn with_foreign_key(mut self, fk: ForeignKey) -> Self {
        self.foreign_keys.push(fk);
        self
    }

    /// Add a column list that the table keeps unique.
    pub fn with_unique_key(mut self, columns: Vec<String>) -> Self {
        self.unique_keys.push(columns);
        self
    }

    /// The columns of the primary key, in table order. The generator
    /// declares a composite primary key in table order, so this is also its
    /// key order.
    pub fn primary_key_columns(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect()
    }

    /// The INTEGER PRIMARY KEY column of the table, which is its rowid, if
    /// it has one.
    pub(crate) fn rowid_alias(&self) -> Option<&ColumnDef> {
        self.single_primary_key()
            .filter(|column| column.data_type == DataType::Integer)
    }

    /// The primary key column of the table, if its primary key has one
    /// column.
    pub(crate) fn single_primary_key(&self) -> Option<&ColumnDef> {
        let mut primary_key = self.columns.iter().filter(|c| c.primary_key);
        match (primary_key.next(), primary_key.next()) {
            (Some(column), None) => Some(column),
            _ => None,
        }
    }

    /// The foreign key that `column` is a child column of, with the position
    /// of `column` in it, if any.
    pub(crate) fn foreign_key_of_column(&self, column: &str) -> Option<(&ForeignKey, usize)> {
        self.foreign_keys.iter().find_map(|fk| {
            fk.columns
                .iter()
                .position(|c| c == column)
                .map(|position| (fk, position))
        })
    }

    /// Returns columns that can be used in WHERE clauses (non-blob types).
    pub(crate) fn filterable_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns
            .iter()
            .filter(|c| c.data_type != DataType::Blob && !c.data_type.is_array())
    }

    /// Returns only array-typed columns.
    pub(crate) fn array_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns.iter().filter(|c| c.data_type.is_array())
    }

    /// Returns columns with a specific data type.
    pub(crate) fn columns_of_type(&self, data_type: DataType) -> impl Iterator<Item = &ColumnDef> {
        self.columns
            .iter()
            .filter(move |c| c.data_type == data_type)
    }
}

/// An index definition in a schema.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Index {
    pub name: String,
    pub table_name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub database: Option<String>,
}

impl Index {
    pub fn new(
        name: impl Into<String>,
        table_name: impl Into<String>,
        columns: Vec<String>,
    ) -> Self {
        Self {
            name: name.into(),
            table_name: table_name.into(),
            columns,
            unique: false,
            database: None,
        }
    }

    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    pub fn in_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    pub fn qualified_name(&self) -> String {
        match &self.database {
            Some(db) => format!("{}.{}", db, self.name),
            None => self.name.clone(),
        }
    }
}

/// A trigger definition in a schema.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Trigger {
    pub name: String,
    pub table_name: String,
    pub database: Option<String>,
    /// What the CREATE TRIGGER statement of the trigger says. `None` when
    /// the schema was not read from an engine, or the statement could not
    /// be read.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub definition: Option<TriggerDefinition>,
}

/// The parts of a CREATE TRIGGER statement that the generator uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerDefinition {
    pub timing: TriggerTiming,
    pub event: TriggerEventKind,
    /// The columns of `UPDATE OF`. Empty for every other event.
    pub update_of: Vec<String>,
    /// The tables and views that the statements of the body write, by the
    /// name that the body gives them.
    pub writes: Vec<String>,
}

impl Trigger {
    pub fn new(name: impl Into<String>, table_name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            table_name: table_name.into(),
            database: None,
            definition: None,
        }
    }

    pub fn in_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Set what the CREATE TRIGGER statement of the trigger says.
    pub fn with_definition(mut self, definition: TriggerDefinition) -> Self {
        self.definition = Some(definition);
        self
    }

    /// Whether the trigger is an INSTEAD OF trigger for `event`. A trigger
    /// whose definition is unknown is not.
    pub(crate) fn is_instead_of(&self, event: TriggerEventKind) -> bool {
        self.definition.as_ref().is_some_and(|definition| {
            definition.timing == TriggerTiming::InsteadOf && definition.event == event
        })
    }

    pub fn qualified_name(&self) -> String {
        match &self.database {
            Some(db) => format!("{}.{}", db, self.name),
            None => self.name.clone(),
        }
    }
}

/// A view in a schema.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct View {
    pub name: String,
    /// The database of the view, with the convention of `Table::database`:
    /// "temp" for a TEMP view, `None` for the main database.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub database: Option<String>,
    /// The columns of the view, as `PRAGMA table_info` reports them. A
    /// column of a view has no constraint. Empty when the engine cannot read
    /// the view, for example after a DROP TABLE of a table that it reads.
    pub columns: Vec<ColumnDef>,
    /// The tables and views that the view reads, by the name that its
    /// SELECT gives them, in FROM order.
    pub sources: Vec<String>,
    /// For each column of the view, the column of a source that the view
    /// shows unchanged, as (source, column), if there is one.
    pub column_sources: Vec<Option<(String, String)>>,
}

impl View {
    /// A view with the given columns and no known sources.
    pub fn new(name: impl Into<String>, columns: Vec<ColumnDef>) -> Self {
        let column_sources = vec![None; columns.len()];
        Self {
            name: name.into(),
            database: None,
            columns,
            sources: Vec::new(),
            column_sources,
        }
    }

    /// Set the database of the view.
    pub fn in_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Set the sources of the view and the source column of each column.
    pub fn with_sources(
        mut self,
        sources: Vec<String>,
        column_sources: Vec<Option<(String, String)>>,
    ) -> Self {
        assert_eq!(
            column_sources.len(),
            self.columns.len(),
            "a view has one column source entry per column"
        );
        self.sources = sources;
        self.column_sources = column_sources;
        self
    }

    /// Returns the qualified view name (e.g. "temp.v" or just "v").
    pub fn qualified_name(&self) -> String {
        match &self.database {
            Some(db) => format!("{}.{}", db, self.name),
            None => self.name.clone(),
        }
    }

    /// The view as a table that a query reads: the columns of the view, no
    /// keys.
    pub(crate) fn as_table(&self) -> Table {
        let table = Table::new(self.name.clone(), self.columns.clone());
        match &self.database {
            Some(db) => table.in_database(db.clone()),
            None => table,
        }
    }

    /// The column of a source that column `index` of the view shows
    /// unchanged, if any.
    pub(crate) fn column_source(&self, index: usize) -> Option<(&str, &str)> {
        self.column_sources
            .get(index)
            .and_then(Option::as_ref)
            .map(|(source, column)| (source.as_str(), column.as_str()))
    }
}

/// Builder for constructing a schema.
#[derive(Debug, Default)]
pub struct SchemaBuilder {
    tables: Vec<Table>,
    indexes: Vec<Index>,
    triggers: Vec<Trigger>,
    views: Vec<View>,
    attached_databases: Vec<String>,
}

impl SchemaBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn table(mut self, table: Table) -> Self {
        self.tables.push(table);
        self
    }

    pub fn view(mut self, view: View) -> Self {
        self.views.push(view);
        self
    }

    /// The tables added so far.
    pub fn tables_so_far(&self) -> &[Table] {
        &self.tables
    }

    pub fn index(mut self, index: Index) -> Self {
        self.indexes.push(index);
        self
    }

    pub fn trigger(mut self, trigger: Trigger) -> Self {
        self.triggers.push(trigger);
        self
    }

    pub fn database(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        if !self.attached_databases.contains(&name) {
            self.attached_databases.push(name);
        }
        self
    }

    pub fn build(self) -> Schema {
        Schema {
            tables: self.tables,
            indexes: self.indexes,
            triggers: self.triggers,
            views: self.views,
            attached_databases: self.attached_databases,
        }
    }
}

/// A schema containing tables, indexes, triggers and views.
#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Schema {
    pub tables: Vec<Table>,
    pub indexes: Vec<Index>,
    pub triggers: Vec<Trigger>,
    /// The views. A view is not in `tables`: only statements that can read
    /// or write a view see it.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Vec::is_empty"))]
    pub views: Vec<View>,
    /// Names of attached databases (e.g. ["aux"]).
    /// Empty means only the main database is available.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Vec::is_empty"))]
    pub attached_databases: Vec<String>,
}

impl Schema {
    /// The views whose columns the engine can read and whose tables and
    /// views exist, also through the views that they read, so that a
    /// statement can read or write them. A TEMP view keeps its columns after
    /// a DROP TABLE of a table of the main database that it reads, directly
    /// or through a view, but a statement on it fails. In SQLite, a TEMP view
    /// that a statement read before the DROP TABLE even keeps the names of
    /// its columns, so a write of it fails with "cannot modify" where Turso
    /// fails with "no such table".
    pub fn readable_views(&self) -> impl Iterator<Item = &View> {
        self.views
            .iter()
            .filter(|view| self.view_is_readable(view, 0))
    }

    /// Whether `view` has columns, and each table and view that it reads
    /// exists, with each such view readable too. `depth` counts the views
    /// that read `view` in the chain: a chain longer than the number of
    /// views has a cycle, and SQLite refuses a view that reads itself.
    fn view_is_readable(&self, view: &View, depth: usize) -> bool {
        depth <= self.views.len()
            && !view.columns.is_empty()
            && view.sources.iter().all(|source| {
                self.tables.iter().any(|t| t.name == *source)
                    || self
                        .views
                        .iter()
                        .any(|v| v.name == *source && self.view_is_readable(v, depth + 1))
            })
    }

    /// This schema with each readable view also in `tables`, as a table
    /// without keys (`View::as_table`), so that a query can read it like a
    /// table. A view needs a column that a condition can test, as every
    /// table has. Without readable views this is a plain copy.
    pub(crate) fn with_views_as_tables(&self) -> Schema {
        let mut schema = self.clone();
        schema.tables.extend(
            self.readable_views()
                .map(View::as_table)
                .filter(|table| table.filterable_columns().next().is_some()),
        );
        schema
    }

    /// Whether `table` is a view that `with_views_as_tables` added.
    pub(crate) fn is_view(&self, table: &Table) -> bool {
        self.views
            .iter()
            .any(|view| view.name == table.name && view.database == table.database)
    }

    /// Returns the view `name` in `database`.
    pub fn view_in_database(&self, name: &str, database: Option<&str>) -> Option<&View> {
        self.views
            .iter()
            .find(|v| v.name == name && v.database.as_deref() == database)
    }

    /// The names of every table, view, index and trigger in every database.
    /// SQLite looks an unqualified name up in the temp database first, so a
    /// new object whose name is none of these cannot hide another one.
    pub(crate) fn object_names(&self) -> HashSet<String> {
        self.tables
            .iter()
            .map(|t| t.name.clone())
            .chain(self.views.iter().map(|v| v.name.clone()))
            .chain(self.indexes.iter().map(|i| i.name.clone()))
            .chain(self.triggers.iter().map(|t| t.name.clone()))
            .collect()
    }

    /// The triggers on the table or view `name` of `database`. A TEMP
    /// trigger can be on an object of another database.
    pub(crate) fn triggers_on(&self, name: &str, database: Option<&str>) -> Vec<&Trigger> {
        self.triggers
            .iter()
            .filter(|trigger| {
                trigger.table_name == name
                    && (trigger.database.as_deref() == database
                        || trigger.database.as_deref() == Some("temp"))
            })
            .collect()
    }

    /// Whether a TEMP trigger on the table or view `name` fires for `event`
    /// with `timing`. A TEMP trigger whose definition is unknown counts.
    pub(crate) fn has_temp_trigger_for(
        &self,
        name: &str,
        timing: TriggerTiming,
        event: TriggerEventKind,
    ) -> bool {
        self.triggers.iter().any(|trigger| {
            trigger.database.as_deref() == Some("temp")
                && trigger.table_name == name
                && trigger.definition.as_ref().is_none_or(|definition| {
                    definition.timing == timing && definition.event == event
                })
        })
    }

    /// Returns all table names in the schema.
    pub(crate) fn table_names(&self) -> HashSet<String> {
        self.tables.iter().map(|t| t.name.clone()).collect()
    }

    /// Returns all table names in a specific database scope.
    pub fn table_names_in_database(&self, database: Option<&str>) -> HashSet<String> {
        self.tables
            .iter()
            .filter(|t| t.database.as_deref() == database)
            .map(|t| t.name.clone())
            .collect()
    }

    /// Returns all index names in the schema.
    pub fn index_names(&self) -> HashSet<String> {
        self.indexes.iter().map(|i| i.name.clone()).collect()
    }

    /// Returns all index names in a specific database scope.
    pub(crate) fn index_names_in_database(&self, database: Option<&str>) -> HashSet<String> {
        self.indexes
            .iter()
            .filter(|i| i.database.as_deref() == database)
            .map(|i| i.name.clone())
            .collect()
    }

    /// Returns all trigger names in the schema.
    pub fn trigger_names(&self) -> HashSet<String> {
        self.triggers.iter().map(|t| t.name.clone()).collect()
    }

    /// Whether a trigger fires on writes to `table`. A TEMP trigger can
    /// target a table of another database.
    pub(crate) fn has_trigger(&self, table: &Table) -> bool {
        self.triggers.iter().any(|trigger| {
            trigger.table_name == table.name
                && (trigger.database == table.database
                    || trigger.database.as_deref() == Some("temp"))
        })
    }

    /// Returns a table by name.
    pub fn get_table(&self, name: &str) -> Option<&Table> {
        self.tables.iter().find(|t| t.name == name)
    }

    /// Returns indexes for a specific table.
    pub fn indexes_for_table(&self, table_name: &str) -> Vec<&Index> {
        self.indexes
            .iter()
            .filter(|i| i.table_name == table_name)
            .collect()
    }

    /// Returns indexes for a specific table in a specific database.
    pub(crate) fn indexes_for_table_in_database(
        &self,
        table_name: &str,
        database: Option<&str>,
    ) -> Vec<&Index> {
        self.indexes
            .iter()
            .filter(|i| i.table_name == table_name && i.database.as_deref() == database)
            .collect()
    }

    /// Returns true if the schema has at least one table.
    pub(crate) fn has_tables(&self) -> bool {
        !self.tables.is_empty()
    }

    /// Returns the table `name` in `database`, where `None` is the main
    /// database (SQLite) or the `public` schema (PostgreSQL).
    pub fn table_in_database(&self, name: &str, database: Option<&str>) -> Option<&Table> {
        self.tables
            .iter()
            .find(|t| t.name == name && t.database.as_deref() == database)
    }

    /// Every column list of `table` that a foreign key can reference or an
    /// ON CONFLICT clause can name: its primary key, its UNIQUE constraints
    /// and its unique indexes. Each list appears once.
    pub(crate) fn candidate_keys(&self, table: &Table) -> Vec<Vec<String>> {
        self.candidate_keys_except_index(table, None)
    }

    /// The candidate keys of `table` that stay after DROP INDEX of the
    /// index named `dropped_index`.
    pub(crate) fn candidate_keys_after_drop(
        &self,
        table: &Table,
        dropped_index: &str,
    ) -> Vec<Vec<String>> {
        self.candidate_keys_except_index(table, Some(dropped_index))
    }

    fn candidate_keys_except_index(&self, table: &Table, except: Option<&str>) -> Vec<Vec<String>> {
        let mut keys: Vec<Vec<String>> = Vec::new();
        let mut push = |key: Vec<String>| {
            if !key.is_empty() && !keys.contains(&key) {
                keys.push(key);
            }
        };
        push(table.primary_key_columns());
        for column in table.columns.iter().filter(|c| c.unique) {
            push(vec![column.name.clone()]);
        }
        for key in &table.unique_keys {
            push(key.clone());
        }
        for index in self.indexes_for_table_in_database(&table.name, table.database.as_deref()) {
            if index.unique && Some(index.name.as_str()) != except {
                push(index.columns.clone());
            }
        }
        keys
    }

    /// The parent table of `fk`, if it exists.
    pub(crate) fn parent_of(&self, fk: &ForeignKey) -> Option<&Table> {
        self.table_in_database(&fk.parent_table, fk.parent_database.as_deref())
    }

    /// The parent columns that `fk` references, matched one to one with its
    /// child columns: the named ones, or the parent's primary key when the
    /// foreign key names none. `None` when the parent does not exist.
    pub(crate) fn referenced_columns(&self, fk: &ForeignKey) -> Option<Vec<String>> {
        if !fk.parent_columns.is_empty() {
            return Some(fk.parent_columns.clone());
        }
        self.parent_of(fk).map(Table::primary_key_columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_column_def_builder() {
        let col = ColumnDef::new("id", DataType::Integer)
            .primary_key()
            .not_null();

        assert_eq!(col.name, "id");
        assert_eq!(col.data_type, DataType::Integer);
        assert!(col.primary_key);
        assert!(!col.nullable);
    }

    #[test]
    fn test_table_filterable_columns() {
        let table = Table::new(
            "test",
            vec![
                ColumnDef::new("id", DataType::Integer),
                ColumnDef::new("data", DataType::Blob),
                ColumnDef::new("name", DataType::Text),
            ],
        );

        let filterable: Vec<_> = table.filterable_columns().collect();
        assert_eq!(filterable.len(), 2);
        assert!(filterable.iter().all(|c| c.data_type != DataType::Blob));
    }

    #[test]
    fn test_schema_builder() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .table(Table::new(
                "posts",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .index(Index::new("idx_users_id", "users", vec!["id".to_string()]))
            .build();

        assert_eq!(schema.tables.len(), 2);
        assert_eq!(schema.indexes.len(), 1);
        assert!(schema.table_names().contains("users"));
        assert!(schema.index_names().contains("idx_users_id"));
    }

    fn view_of(name: &str, source: &str) -> View {
        View::new(name, vec![ColumnDef::new("x", DataType::Integer)]).with_sources(
            vec![source.to_string()],
            vec![Some((source.to_string(), "x".to_string()))],
        )
    }

    #[test]
    fn readable_views_have_columns_and_existing_sources() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .view(view_of("v", "t"))
            .view(view_of("w", "v"))
            .view(view_of("gone", "dropped"))
            .view(view_of("over_gone", "gone"))
            .view(View::new("broken", Vec::new()))
            .view(view_of("over_broken", "broken"))
            .view(view_of("cycle_a", "cycle_b"))
            .view(view_of("cycle_b", "cycle_a"))
            .build();
        let readable: Vec<&str> = schema.readable_views().map(|v| v.name.as_str()).collect();
        assert_eq!(readable, ["v", "w"]);
        let tables: Vec<String> = schema
            .with_views_as_tables()
            .tables
            .iter()
            .map(|t| t.name.clone())
            .collect();
        assert_eq!(tables, ["t", "v", "w"]);
        assert!(schema.is_view(&schema.views[0].as_table()));
        assert!(!schema.is_view(&schema.tables[0]));
        assert!(schema.object_names().contains("broken"));
    }

    #[test]
    fn a_trigger_is_instead_of_the_event_of_its_definition() {
        let trigger = |timing| {
            Trigger::new("trg", "v").with_definition(TriggerDefinition {
                timing,
                event: TriggerEventKind::Update,
                update_of: vec!["a".to_string()],
                writes: Vec::new(),
            })
        };
        let instead_of = trigger(TriggerTiming::InsteadOf);
        assert!(instead_of.is_instead_of(TriggerEventKind::Update));
        assert!(!instead_of.is_instead_of(TriggerEventKind::Delete));
        assert!(!trigger(TriggerTiming::After).is_instead_of(TriggerEventKind::Update));
        assert!(!Trigger::new("unknown", "v").is_instead_of(TriggerEventKind::Update));
    }

    #[test]
    fn test_scoped_names_keep_main_and_temp_separate() {
        let schema = SchemaBuilder::new()
            .database("temp")
            .table(Table::new(
                "shadowed",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .table(
                Table::new("shadowed", vec![ColumnDef::new("id", DataType::Integer)])
                    .in_database("temp"),
            )
            .index(Index::new(
                "shadowed_idx",
                "shadowed",
                vec!["id".to_string()],
            ))
            .index(
                Index::new("shadowed_idx", "shadowed", vec!["id".to_string()]).in_database("temp"),
            )
            .build();

        assert_eq!(
            schema.table_names_in_database(None),
            HashSet::from([String::from("shadowed")])
        );
        assert_eq!(
            schema.table_names_in_database(Some("temp")),
            HashSet::from([String::from("shadowed")])
        );
        assert_eq!(
            schema.index_names_in_database(None),
            HashSet::from([String::from("shadowed_idx")])
        );
        assert_eq!(
            schema.index_names_in_database(Some("temp")),
            HashSet::from([String::from("shadowed_idx")])
        );
    }
}
