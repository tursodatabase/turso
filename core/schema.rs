use crate::alloc::vec;
use crate::alloc::TursoFromIterator;
use crate::alloc::*;
use crate::incremental::view::IncrementalView;
use crate::incremental::view::{
    create_dbsp_state_index, dbsp_version_marker_table_name, DBSP_CIRCUIT_VERSION,
};
use crate::index_method::{IndexMethodAttachment, IndexMethodConfiguration};
use crate::namespace::{demangle_name, mangle_name, NamespaceId, NamespaceRef};
use crate::return_if_io;
use crate::schema::ident::{Ident, IdentRules, SqliteIdentRules};
use crate::stats::AnalyzeStats;
use crate::sync::RwLock;
use crate::translate::expr::{
    bind_stored_self_reference, walk_expr, walk_expr_mut, SelfReference, WalkControl,
};
use crate::translate::index::{resolve_index_method_parameters, resolve_sorted_columns};
use crate::translate::planner::ROWID_STRS;
use crate::translate::schema::type_def_uses_type;
use crate::type_ordering::TypeOrdering;
use crate::types::IOResultOr;
use crate::types::StrictType;
use crate::types::{Conversion, UserType};
use crate::types::{IOResult, ImmutableRecord, ImmutableRecordRef};
use crate::util::{is_builtin_strict_type, normalize_ident};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::CursorID;
use crate::{turso_assert, turso_debug_assert};
use smallvec::SmallVec;

/// Simple view structure for non-materialized views
#[derive(Debug, Clone)]
pub struct View {
    pub name: String,
    pub sql: String,
    pub select_stmt: ast::Select,
    pub columns: Vec<Column>,
    pub(crate) explicit_columns: Vec<String>,
}

impl View {
    fn new(
        name: String,
        sql: String,
        select_stmt: ast::Select,
        columns: Vec<Column>,
        explicit_columns: Vec<String>,
    ) -> Self {
        Self {
            name,
            sql,
            select_stmt,
            columns,
            explicit_columns,
        }
    }
}

/// Type alias for regular views collection
type ViewsMap = HashMap<String, Arc<View>>;

/// Trigger structure
#[derive(Debug, Clone)]
pub struct Trigger {
    pub name: String,
    pub(crate) table_name: String,
    pub time: crate::ast::TriggerTime,
    pub event: crate::ast::TriggerEvent,
    pub(crate) for_each_row: bool,
    pub(crate) when_clause: Option<crate::ast::Expr>,
    pub(crate) temporary: bool,
    /// For temp triggers that target a table in a specific database.
    /// - `None` — the trigger was created without a db qualifier and
    ///   targets a table in its own schema (or, if it's a temp trigger
    ///   and no temp shadow exists, the parent schema's table).
    /// - `Some(MAIN_DB_ID | TEMP_DB_ID | <attached_id>)` — resolved
    ///   qualifier.
    /// - `Some(crate::INVALID_DB_ID)` — the qualifier referenced an
    ///   attached db name that could not be resolved at parse time
    ///   (e.g. reloading `CREATE TEMP TRIGGER ... ON aux.x` when
    ///   `aux` is not attached). The trigger never fires against a
    ///   real db, which is the correct fail-safe behaviour.
    pub(crate) target_database_id: Option<usize>,
    /// What the catalog that stores the trigger keeps for it. For a trigger
    /// of `sqlite_schema`, this is a [`SqliteTriggerData`]. The code that
    /// selects and fires triggers does not read it.
    pub(crate) catalog_data: Arc<dyn std::any::Any + Send + Sync>,
}

impl Trigger {
    /// The database qualifier of the trigger's `ON db.t` clause as its SQL
    /// writes it, or `None` when the table name is unqualified (or the SQL
    /// does not parse). SQLite resolves that qualifier by name.
    pub(crate) fn written_table_qualifier(
        &self,
        dialect: &dyn crate::dialect::Dialect,
    ) -> Option<ast::Name> {
        match crate::dialect::parse_statement(dialect, &SqliteTriggerData::of(self).sql) {
            Ok(Some(ast::Cmd::Stmt(ast::Stmt::CreateTrigger { tbl_name, .. }))) => {
                tbl_name.namespace
            }
            _ => None,
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        name: String,
        table_name: String,
        time: Option<crate::ast::TriggerTime>,
        event: crate::ast::TriggerEvent,
        for_each_row: bool,
        when_clause: Option<crate::ast::Expr>,
        temporary: bool,
        target_database_id: Option<usize>,
        catalog_data: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        Self {
            name,
            table_name,
            time: time.unwrap_or(crate::ast::TriggerTime::Before),
            event,
            for_each_row,
            when_clause,
            temporary,
            target_database_id,
            catalog_data,
        }
    }

    /// A trigger of FOR EACH ROW without WHEN, on the table `table_name` of a
    /// database that is not temp, which the catalog of a dialect stores.
    /// `catalog_data` is what the catalog keeps for it. The dialect gives it
    /// to core in [crate::dialect::Dialect::table_triggers].
    pub fn of_catalog(
        name: String,
        table_name: String,
        time: crate::ast::TriggerTime,
        event: crate::ast::TriggerEvent,
        catalog_data: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        Self::new(
            name,
            table_name,
            Some(time),
            event,
            true,
            None,
            false,
            None,
            catalog_data,
        )
    }

    /// What the catalog that stores the trigger keeps for it.
    pub fn catalog_data(&self) -> &(dyn std::any::Any + Send + Sync) {
        self.catalog_data.as_ref()
    }
}

use crate::ast::{
    self, ColumnDefinition, Expr, InitDeferredPred, Literal, Name, NullsOrder, RefAct, ResolveType,
    SortOrder, TypeOperator,
};
use crate::ast::{Cmd, CreateTableBody, Stmt};
use crate::dialect::{
    identity_table_sql_marker, ForeignKeyColumnCountCheck, ForeignKeyComparison,
    ForeignKeyComparisonLookup, ForeignKeyOrder,
};
use crate::storage::btree::{BTreeCursor, CursorTrait};
use crate::sync::Arc;
use crate::sync::Mutex;
use crate::translate::collate::{key_collation, CollationSeq, TextCollation};
use crate::translate::expr::expr_type::{
    column_type, primitive_value_type, stored_value_type, BuiltinType, ExprType,
};
use crate::translate::plan::{BitSet, ColumnMask, Plan};
use crate::util::{column_declared_type, type_from_name, UnparsedFromSqlIndex};
use crate::Result;
use crate::{bail_parse_error, LimboError, Pager, SymbolTable, ValueRef, VirtualTable};
use bitflags::bitflags;
use column_info::{ColumnInfo, NewColumnInfoParams};
use core::fmt;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::OnceLock;
use tracing::trace;

const CUSTOM_TYPES_REMOVED_ADVICE: &str = "Custom types were removed from this version of Turso. Open the database with an older version of Turso that supports custom types, and export the data.";
pub const SCHEMA_TABLE_NAME: &str = "sqlite_schema";
pub(crate) const SCHEMA_TABLE_NAME_ALT: &str = "sqlite_master";
pub(crate) const TEMP_SCHEMA_TABLE_NAME: &str = "sqlite_temp_schema";
pub(crate) const TEMP_SCHEMA_TABLE_NAME_ALT: &str = "sqlite_temp_master";
pub(crate) const SQLITE_SEQUENCE_TABLE_NAME: &str = "sqlite_sequence";
pub const TURSO_TYPES_TABLE_NAME: &str = "__turso_internal_types";
pub(crate) const DBSP_TABLE_PREFIX: &str = "__turso_internal_dbsp_state_v";
/// Hidden per-view value-multiset table backing MIN/MAX and DISTINCT
/// aggregates.
pub(crate) const DBSP_MULTISET_TABLE_PREFIX: &str = "__turso_internal_dbsp_multiset_v";
/// Hidden z-set integral for an operator output consumed as a join
/// arrangement.
pub(crate) const DBSP_ARRANGEMENT_TABLE_PREFIX: &str = "__turso_internal_dbsp_arrangement_v";
/// Hidden storage-version marker owned by every materialized view, including
/// views whose maintenance circuit has no stateful operators.
pub(crate) const DBSP_METADATA_TABLE_PREFIX: &str = "__turso_internal_dbsp_metadata_v";
pub const TURSO_INTERNAL_PREFIX: &str = "__turso_internal_";
pub const SEQ_BACKING_TABLE_PREFIX: &str = "__turso_internal_seq_";
// Prefix for the hidden sequence *name* owned by an AUTOINCREMENT table.
// This is not itself a table name. Its physical backing table is still named
// by applying SEQ_BACKING_TABLE_PREFIX to the full sequence name.
pub const AUTOINCREMENT_SEQ_PREFIX: &str = "__turso_internal_autoincrement_";

/// Name of the hidden sequence owned by an AUTOINCREMENT table.
pub fn autoincrement_sequence_name(table_name: &str) -> String {
    String::from(AUTOINCREMENT_SEQ_PREFIX) + table_name
}

struct SequenceBackingTableSource {
    sequence_name: String,
    root_page: i64,
    num_columns: usize,
}

struct SequenceMetadata {
    // is_called intentionally omitted from descriptor reconstruction —
    // the runtime watermark (including is_called) is always read from
    // the backing-table row at nextval time, not seeded from schema.
    start: i64,
    increment: i64,
    min: i64,
    max: i64,
    cycle: bool,
}

use crate::util::quote_identifier as quote_ident;

pub mod alter_table;
pub mod builtin;
mod foreign_key_columns;
pub mod ident;
mod indexes;
pub(crate) mod load;
mod sqlite_trigger_data;
pub mod type_key;
pub mod type_registry;
pub mod view;

pub(crate) use foreign_key_columns::typed_key_column_comparison;
pub use foreign_key_columns::{ForeignKeyColumn, ParentKeyColumn};
pub use sqlite_trigger_data::SqliteTriggerData;

/// Recursively rewrite `Expr::Id("value")` (case-insensitive) to `Expr::Id(col_name)`.
fn rewrite_value_to_column(expr: &ast::Expr, col_name: &str) -> Box<ast::Expr> {
    let mut cloned = expr.clone();
    let _ = walk_expr_mut(&mut cloned, &mut |e| {
        if let ast::Expr::Id(name) = e {
            if name.as_str().eq_ignore_ascii_case("value") {
                *e = ast::Expr::Id(ast::Name::exact(col_name.to_string()));
            }
        }
        Ok(WalkControl::Continue)
    });
    Box::new(cloned)
}

/// Field definition within a StructDef.
#[derive(Debug, Clone)]
pub struct StructFieldDef {
    pub name: String,
    pub base_affinity: Affinity,
    pub(crate) type_name: String,
}

/// Definition for a STRUCT composite type.
#[derive(Debug, Clone)]
pub struct StructDef {
    pub fields: Vec<StructFieldDef>,
}

/// Variant definition within a UnionDef.
#[derive(Debug, Clone)]
pub struct UnionVariantDef {
    tag_name: String,
    pub(crate) tag_index: u8,
    pub base_affinity: Affinity,
    pub(crate) type_name: String,
}

/// Definition for a UNION discriminated union type.
#[derive(Debug, Clone)]
pub struct UnionDef {
    pub(crate) variants: Vec<UnionVariantDef>,
    /// Cached variant tag names for `UnionTag` instructions.
    /// Built once at type registration time so we don't rebuild per-instruction.
    pub(crate) tag_names: Arc<[String]>,
}

/// The kind-specific payload of a custom type.
#[derive(Debug, Clone)]
pub enum TypeDefKind {
    Custom {
        params: std::vec::Vec<ast::TypeParam>,
        base: String,
        encode: Option<Conversion>,
        coerce: Option<Conversion>,
        /// What a CAST to the type does to its value before the type stores
        /// it (see `Type::cast`).
        cast: Option<Conversion>,
        /// The kinds of value the type reads as and stores. `None` only while
        /// the type is being registered (see Schema::update_value_types).
        kinds: Option<BuiltinType>,
        operators: std::vec::Vec<TypeOperator>,
        /// How operators such as `+` and `-x` run on values of this type.
        operator_signatures: std::vec::Vec<OperatorSignature>,
        default: Option<Box<ast::Expr>>,
        /// The labels of an enum type, in the order it sorts them.
        enum_values: Option<Arc<[crate::types::EnumValue]>>,
        /// The identity of an enum type.
        enum_identity: Option<u64>,
    },
    Struct(StructDef),
    Union(UnionDef),
}

/// One way an operator runs when an operand has a custom type: `args[0] op
/// args[1]`, or `op args[0]` for a prefix operator such as `-x`, runs `func`,
/// or SQLite's operator when `func` is `None`.
#[derive(Debug, Clone)]
pub struct OperatorSignature {
    /// One of [BINARY_OPERATORS] or [PREFIX_OPERATORS].
    pub op: &'static str,
    /// One operand for a prefix operator, two for a binary one.
    pub args: std::vec::Vec<OperatorArg>,
    pub func: Option<String>,
    /// The type `func` returns. `None` when SQLite's operator runs.
    pub result: Option<&'static str>,
}
/// An operand that a signature accepts. "This type" is the type that declares
/// the signature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorArg {
    /// A literal that this type's ENCODE accepts. It is encoded before the call.
    EncodableLiteral,
    /// Any value of this type.
    Value,
    /// A value SQLite can compute with: anything without a custom type, or a
    /// value of a type whose only way to run the operator is SQLite's.
    PlainValue,
    /// A `PlainValue` that is an integer, or whose type is not known before the
    /// statement runs, such as a parameter. The function rejects anything else.
    Integer,
    /// A `PlainValue` that is neither a `Real` nor a blob.
    Exact,
    /// A REAL value: a REAL column, a CAST to REAL, arithmetic on two plain
    /// values. A decimal written in the statement, such as `0.5`, `-0.5` or
    /// the `0.5` of `(SELECT 0.5)`, is not one: as in PostgreSQL, it is an
    /// exact number.
    Real,
}

/// The operators whose function an operand's custom type decides. Comparisons
/// are decided separately, and unary `+` gives its operand unchanged.
pub const BINARY_OPERATORS: [&str; 9] = ["+", "-", "*", "/", "%", "&", "|", "<<", ">>"];
pub const PREFIX_OPERATORS: [&str; 2] = ["-", "~"];

/// Custom type definition, loaded from sqlite_turso_types
#[derive(Debug, Clone)]
/// A fully-resolved custom type: the chain of TypeDefs from the named type
/// up to the ultimate primitive, plus the primitive name itself.
pub struct ResolvedType {
    /// The ultimate primitive type name (e.g., "integer", "text", "blob").
    pub(crate) primitive: String,
    /// TypeDefs from child (the named type) to ancestor (closest to primitive).
    pub chain: Vec<Arc<TypeDef>>,
}

impl ResolvedType {
    /// The leaf (directly named) type definition.
    pub(crate) fn leaf(&self) -> &TypeDef {
        &self.chain[0]
    }

    /// Whether the leaf type is a domain.
    pub(crate) fn is_domain(&self) -> bool {
        self.chain[0].is_domain
    }

    /// The order values of the type compare in. A domain has the order of the
    /// type it is based on.
    pub(crate) fn ordering(&self) -> Option<TypeOrdering> {
        self.base_type().and_then(|type_def| type_def.ordering())
    }

    /// The affinity that a comparison with a value of the type uses: that of
    /// the values the type reads as, or that of the stored form when the type
    /// has an order of its own. A column of the type and a CAST to the type
    /// compare by it.
    pub(crate) fn comparison_affinity(&self) -> Affinity {
        match self.ordering() {
            Some(ordering) if ordering.compares_operands_unconverted() => Affinity::None,
            Some(_) => Affinity::affinity(&self.primitive),
            None => self.leaf().stored_type().affinity(),
        }
    }

    /// The first type in the chain that is not a domain: the type itself, or
    /// the type a domain is based on. None for a domain over a plain SQLite
    /// type, such as `CREATE DOMAIN pos AS integer`.
    pub(crate) fn base_type(&self) -> Option<&Arc<TypeDef>> {
        self.chain.iter().find(|type_def| !type_def.is_domain)
    }

    /// The SQL type the type takes as input: the `value` type of the type, or
    /// of the type a domain is based on, or the plain type a domain is based
    /// on.
    fn input_type(&self) -> &str {
        self.base_type()
            .map_or(self.primitive.as_str(), |type_def| {
                type_def.value_input_type()
            })
    }

    /// The storage class of the values the type stores: that of its BASE, or
    /// of the plain type a domain is based on.
    pub(crate) fn storage_class(&self) -> crate::Result<crate::types::StorageClass> {
        match StrictType::named(&self.primitive) {
            Some(StrictType::Stores(storage_class)) => Ok(storage_class),
            Some(StrictType::Any) | None => Err(crate::LimboError::InternalError(format!(
                "type {} is based on {}, which is not INTEGER, REAL, TEXT or BLOB",
                self.leaf().name,
                self.primitive
            ))),
        }
    }

    pub(crate) fn reads_stored_values_unchanged(&self) -> bool {
        self.chain
            .iter()
            .all(|td| matches!(td.kind, TypeDefKind::Custom { .. }))
    }

    /// Find the first DEFAULT expression in the type chain (child first, then ancestors).
    /// Matches PostgreSQL: a child domain inherits the parent's DEFAULT when it
    /// doesn't declare its own.
    pub(crate) fn default_expr(&self) -> Option<&ast::Expr> {
        self.chain.iter().find_map(|td| td.default_expr())
    }

    /// Whether storing a value of the type may change it: some type in the
    /// chain has an ENCODE or a COERCE.
    pub(crate) fn has_encode_or_coerce(&self) -> bool {
        self.chain.iter().any(|td| td.has_encode_or_coerce())
    }

    /// Whether the type refuses NULL: some type in the chain is NOT NULL.
    pub(crate) fn not_null(&self) -> bool {
        self.chain.iter().any(|td| td.not_null)
    }

    /// Whether values of the type take a COLLATE. A domain answers as its
    /// base type does, and a domain over a SQLite type takes one when that
    /// type is text.
    fn accepts_collate(&self) -> bool {
        self.chain
            .iter()
            .find_map(|td| td.accepts_collate)
            .unwrap_or_else(|| self.primitive == "text")
    }
}

#[derive(Debug, Clone)]
pub struct TypeDef {
    pub(crate) name: String,
    pub(crate) key: type_key::TypeKey,
    pub is_builtin: bool,
    pub(crate) not_null: bool,
    /// Whether this is a domain (CREATE DOMAIN) vs a custom type (CREATE TYPE).
    pub is_domain: bool,
    /// The offsets a RANGE frame over values of the type may have. None for a
    /// domain, which takes the offsets of the type it is based on.
    pub(crate) range_offsets: Option<RangeOffsets>,
    /// Whether values of the type take a COLLATE, as PostgreSQL's text types
    /// do. None for a domain, which takes the answer of its base type.
    pub(crate) accepts_collate: Option<bool>,
    /// The order of the values of the type (see `Type::order`). A domain
    /// takes the order of its base type, and a STRUCT or UNION has none.
    pub(crate) order: crate::types::Order,
    /// Whether a comparison and the other conditions give a value of this
    /// type (see `Type::is_type_of_conditions`). False for a domain, a user
    /// type and a STRUCT or UNION.
    pub is_type_of_conditions: bool,
    /// Whether the type is a pseudo-type (see `Type::is_pseudo`), which no
    /// column has.
    pub is_pseudo: bool,
    /// FIXME(pg-catalog): This field hand-codes that pg_cast has entries from jsonb to boolean, smallint, integer, bigint, real, double precision and numeric, and none from the other types that read text. A lookup in a pg_cast table replaces this.
    /// Whether values of the type may be cast to number and boolean types, as
    /// PostgreSQL casts jsonb to the integer types, real, double precision,
    /// numeric and boolean. A CAST
    /// from a type that reads text is refused otherwise (see
    /// `Schema::refuses_non_text_input`). False for a domain, user type and
    /// STRUCT or UNION; a domain takes the answer of the types under it.
    pub(crate) casts_to_numbers_and_booleans: bool,
    /// OUTPUT of the type (see `Type::output`). None for a domain, a user
    /// type and a STRUCT or UNION.
    pub output: Option<crate::types::TextOutput>,
    /// The subscripts of the type (see `Type::subscript`). None for a domain,
    /// a user type and a STRUCT or UNION.
    pub(crate) subscript: Option<crate::types::Subscript>,
    /// Whether the type may be named without its parameters (see
    /// `Type::params_optional`). False for a domain, a user type and a STRUCT
    /// or UNION.
    pub(crate) params_optional: bool,
    /// The type of the elements when values of the type are arrays.
    pub(crate) array_element: Option<String>,
    /// Original SQL for round-trip persistence. Stored verbatim from creation.
    pub sql: String,
    /// CHECK constraints from CREATE DOMAIN, stored as first-class data.
    /// Empty for regular CREATE TYPE definitions.
    pub domain_checks: std::vec::Vec<ast::DomainConstraint>,
    pub kind: TypeDefKind,
}

impl TypeDef {
    /// The text that the schema stores the type under: its key.
    pub fn stored_name(&self) -> &str {
        &self.name
    }

    pub fn key(&self) -> &type_key::TypeKey {
        &self.key
    }

    pub(crate) fn registry_key(&self) -> String {
        self.key.registry_key()
    }

    pub(crate) fn namespace(&self) -> Option<NamespaceId> {
        self.key.namespace()
    }

    /// The name that a user wrote for the type.
    pub fn display_name(&self) -> &str {
        self.key.name()
    }

    /// The name of the CHECK constraint at `index` of `domain_checks`: the
    /// name that CREATE DOMAIN gave it, or `<domain>_<index>`.
    pub fn domain_check_name(&self, index: usize) -> String {
        self.domain_checks[index]
            .name
            .clone()
            .unwrap_or_else(|| format!("{}_{index}", self.display_name()))
    }

    /// Returns true if this is a STRUCT type.
    pub(crate) fn is_struct(&self) -> bool {
        matches!(self.kind, TypeDefKind::Struct(_))
    }

    /// Returns true if this is a UNION type.
    pub(crate) fn is_union(&self) -> bool {
        matches!(self.kind, TypeDefKind::Union(_))
    }

    /// Returns the StructDef if this is a STRUCT type.
    pub(crate) fn struct_def(&self) -> Option<&StructDef> {
        match &self.kind {
            TypeDefKind::Struct(sd) => Some(sd),
            _ => None,
        }
    }

    /// Returns the UnionDef if this is a UNION type.
    pub(crate) fn union_def(&self) -> Option<&UnionDef> {
        match &self.kind {
            TypeDefKind::Union(ud) => Some(ud),
            _ => None,
        }
    }

    /// The ENCODE of the type (Custom types only).
    pub(crate) fn encode(&self) -> Option<&Conversion> {
        match &self.kind {
            TypeDefKind::Custom { encode, .. } => encode.as_ref(),
            _ => None,
        }
    }

    /// The COERCE of the type (Custom types only).
    pub(crate) fn coerce(&self) -> Option<&Conversion> {
        match &self.kind {
            TypeDefKind::Custom { coerce, .. } => coerce.as_ref(),
            _ => None,
        }
    }

    /// Whether storing a value of this type may change it.
    fn has_encode_or_coerce(&self) -> bool {
        self.encode().is_some() || self.coerce().is_some()
    }

    /// What a CAST to the type does to its value before the type stores it
    /// (Custom types only).
    pub fn cast(&self) -> Option<&Conversion> {
        match &self.kind {
            TypeDefKind::Custom { cast, .. } => cast.as_ref(),
            _ => None,
        }
    }

    /// Whether a column of this type is not the same as a column of its base type: a
    /// STRUCT or UNION, or a type that converts values when it stores them.
    /// A type with at most a COERCE check, such as varchar(n), is not, because its
    /// values stay what they were stored as.
    pub(crate) fn changes_stored_value(&self) -> bool {
        self.is_struct() || self.is_union() || self.encode().is_some()
    }

    /// Returns the base type name.
    pub fn base(&self) -> &str {
        match &self.kind {
            TypeDefKind::Custom { base, .. } => base,
            TypeDefKind::Struct(_) | TypeDefKind::Union(_) => "blob",
        }
    }

    /// Returns the params (Custom types only, empty for Struct/Union).
    pub fn params(&self) -> &[ast::TypeParam] {
        match &self.kind {
            TypeDefKind::Custom { params, .. } => params,
            _ => &[],
        }
    }

    /// The labels of an enum type, in the order it sorts them.
    pub(crate) fn enum_values(&self) -> Option<&[crate::types::EnumValue]> {
        match &self.kind {
            TypeDefKind::Custom { enum_values, .. } => enum_values.as_deref(),
            TypeDefKind::Struct(_) | TypeDefKind::Union(_) => None,
        }
    }

    /// The identity of an enum type, which stays the same when its labels
    /// change.
    pub(crate) fn enum_identity(&self) -> Option<u64> {
        match &self.kind {
            TypeDefKind::Custom { enum_identity, .. } => *enum_identity,
            TypeDefKind::Struct(_) | TypeDefKind::Union(_) => None,
        }
    }

    /// How values of the type compare, when it has its own order.
    pub(crate) fn ordering(&self) -> Option<TypeOrdering> {
        match &self.order {
            crate::types::Order::Own(ordering) => Some(ordering.clone()),
            crate::types::Order::Stored | crate::types::Order::Unordered => None,
        }
    }

    /// The kind of value the type stores. STRUCT and UNION values are blobs.
    pub fn stored_type(&self) -> BuiltinType {
        self.kinds()
    }

    /// Whether the type's kinds are still to be worked out, which is only
    /// the case while it is being registered.
    fn kinds_pending(&self) -> bool {
        matches!(self.kind, TypeDefKind::Custom { kinds: None, .. })
    }

    fn kinds(&self) -> BuiltinType {
        match &self.kind {
            TypeDefKind::Custom {
                kinds: Some(kinds), ..
            } => *kinds,
            TypeDefKind::Custom { kinds: None, .. } => panic!(
                "kinds of type {} were read before they were worked out",
                self.name
            ),
            TypeDefKind::Struct(_) | TypeDefKind::Union(_) => BuiltinType::Blob,
        }
    }

    fn set_kinds(&mut self, new_kinds: BuiltinType) {
        match &mut self.kind {
            TypeDefKind::Custom { kinds, .. } => *kinds = Some(new_kinds),
            TypeDefKind::Struct(_) | TypeDefKind::Union(_) => {
                unreachable!("STRUCT and UNION types are never pending")
            }
        }
    }

    /// Whether ORDER BY and CREATE INDEX accept values of the type: it has an
    /// order.
    fn is_sortable(&self) -> bool {
        !matches!(self.order, crate::types::Order::Unordered)
    }

    /// Returns the operators (Custom types only, empty for Struct/Union).
    pub(crate) fn operators(&self) -> &[TypeOperator] {
        match &self.kind {
            TypeDefKind::Custom { operators, .. } => operators,
            _ => &[],
        }
    }

    /// Whether arithmetic with an integer or a decimal gives a value of this
    /// type, as `numeric + 1` gives a numeric.
    pub fn computes_with_exact_numbers(&self) -> bool {
        self.all_operator_signatures().iter().any(|signature| {
            signature.args.contains(&OperatorArg::Exact)
                && signature
                    .result
                    .is_some_and(|result| result.eq_ignore_ascii_case(&self.name))
        })
    }

    /// How `op` with `operand_count` operands can run on a value of this type,
    /// most specific first.
    pub(crate) fn operator_signatures<'a>(
        &'a self,
        op: &'a str,
        operand_count: usize,
    ) -> impl Iterator<Item = &'a OperatorSignature> {
        self.all_operator_signatures()
            .iter()
            .filter(move |s| s.op == op && s.args.len() == operand_count)
    }

    /// Every operator signature of the type, declared or built in.
    fn all_operator_signatures(&self) -> &[OperatorSignature] {
        match &self.kind {
            TypeDefKind::Custom {
                operator_signatures,
                ..
            } => operator_signatures,
            _ => &[],
        }
    }

    /// Returns the default expression (Custom types only).
    pub(crate) fn default_expr(&self) -> Option<&ast::Expr> {
        match &self.kind {
            TypeDefKind::Custom { default, .. } => default.as_deref(),
            _ => None,
        }
    }

    /// Find a struct field by name. Returns (field_index, &StructFieldDef).
    pub(crate) fn find_struct_field(&self, name: &str) -> Option<(usize, &StructFieldDef)> {
        self.struct_def().and_then(|sd| {
            sd.fields
                .iter()
                .enumerate()
                .find(|(_, f)| f.name.eq_ignore_ascii_case(name))
        })
    }

    /// Resolve a tag name to its numeric index within this union type.
    /// Returns None if this is not a union or the variant doesn't exist.
    pub(crate) fn resolve_union_tag_index(&self, tag_name: &str) -> Option<u8> {
        self.find_union_variant(tag_name).map(|(idx, _)| idx)
    }

    /// Find a union variant by tag name. Returns (tag_index, &UnionVariantDef).
    pub(crate) fn find_union_variant(&self, name: &str) -> Option<(u8, &UnionVariantDef)> {
        self.union_def().and_then(|ud| {
            ud.variants
                .iter()
                .find(|v| v.tag_name.eq_ignore_ascii_case(name))
                .map(|v| (v.tag_index, v))
        })
    }

    /// The definition of the built-in type `ty`: a type that is written in
    /// Rust and that every database of the dialect has.
    fn builtin(ty: &dyn crate::types::Type) -> crate::Result<Self> {
        let Some(stored) = primitive_value_type(ty.base()) else {
            return Err(crate::LimboError::InternalError(format!(
                "built-in type {} has BASE {}",
                ty.name(),
                ty.base()
            )));
        };
        Ok(Self::from_type(ty, true, Some(stored), String::new()))
    }

    /// Construct a TypeDef from a parsed CREATE TYPE statement.
    fn from_create_type(
        enum_ranks: &crate::type_ordering::EnumRanks,
        rank_source: crate::type_ordering::RankSource,
        type_name: &str,
        body: &ast::CreateTypeBody,
        sql: String,
    ) -> crate::Result<Self> {
        Ok(match body {
            ast::CreateTypeBody::Enum { labels, identity } => {
                let values = crate::types::resolve_enum_values(labels)?;
                let identity =
                    identity.unwrap_or_else(|| crate::types::enum_identity_of(type_name, &values));
                Self::from_type(
                    &UserType::enumeration(type_name, identity, enum_ranks, rank_source, values)?,
                    false,
                    None,
                    sql,
                )
            }
            ast::CreateTypeBody::Struct(fields) => {
                let struct_fields: Vec<StructFieldDef> = fields
                    .iter()
                    .map(|f| {
                        let type_name = column_declared_type(&f.field_type.name);
                        StructFieldDef {
                            name: f.name.to_string(),
                            base_affinity: Affinity::affinity(&type_name),
                            type_name,
                        }
                    })
                    .try_collect()?;
                Self {
                    name: type_name.to_string(),
                    key: type_key::TypeKey::parse(type_name),
                    is_builtin: false,
                    not_null: false,
                    is_domain: false,
                    range_offsets: Some(RangeOffsets::None),
                    accepts_collate: Some(false),
                    order: crate::types::Order::Unordered,
                    is_type_of_conditions: false,
                    is_pseudo: false,
                    casts_to_numbers_and_booleans: false,
                    output: None,
                    subscript: None,
                    params_optional: false,
                    array_element: None,
                    sql,
                    domain_checks: std::vec::Vec::new(),
                    kind: TypeDefKind::Struct(StructDef {
                        fields: struct_fields,
                    }),
                }
            }
            ast::CreateTypeBody::Union(fields) => {
                if fields.len() > 256 {
                    return Err(crate::LimboError::ParseError(format!(
                        "UNION type cannot have more than 256 variants (got {})",
                        fields.len()
                    )));
                }
                let variants: Vec<UnionVariantDef> = fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let type_name = column_declared_type(&f.field_type.name);
                        UnionVariantDef {
                            tag_name: f.name.to_string(),
                            tag_index: i as u8,
                            base_affinity: Affinity::affinity(&type_name),
                            type_name,
                        }
                    })
                    .try_collect()?;
                Self {
                    name: type_name.to_string(),
                    key: type_key::TypeKey::parse(type_name),
                    is_builtin: false,
                    not_null: false,
                    is_domain: false,
                    range_offsets: Some(RangeOffsets::None),
                    accepts_collate: Some(false),
                    order: crate::types::Order::Unordered,
                    is_type_of_conditions: false,
                    is_pseudo: false,
                    casts_to_numbers_and_booleans: false,
                    output: None,
                    subscript: None,
                    params_optional: false,
                    array_element: None,
                    sql,
                    domain_checks: std::vec::Vec::new(),
                    kind: TypeDefKind::Union(UnionDef {
                        // Arc<[T]> is a shared-pointer boundary: collect directly,
                        // skipping the intermediate allocator Vec.
                        tag_names: variants.iter().map(|v| v.tag_name.clone()).collect(),
                        variants,
                    }),
                }
            }
        })
    }

    /// The definition of the type `ty`. `kinds` is None for a user type,
    /// whose kinds are worked out once it is registered.
    fn from_type(
        ty: &dyn crate::types::Type,
        is_builtin: bool,
        kinds: Option<BuiltinType>,
        sql: String,
    ) -> Self {
        Self {
            name: ty.name().to_string(),
            key: type_key::TypeKey::parse(ty.name()),
            is_builtin,
            not_null: false,
            is_domain: false,
            range_offsets: Some(ty.range_offsets()),
            accepts_collate: Some(ty.accepts_collate()),
            order: ty.order(),
            is_type_of_conditions: ty.is_type_of_conditions(),
            is_pseudo: ty.is_pseudo(),
            casts_to_numbers_and_booleans: ty.casts_to_numbers_and_booleans(),
            output: ty.output(),
            subscript: ty.subscript(),
            params_optional: ty.params_optional(),
            array_element: ty.array_element().map(str::to_string),
            sql,
            domain_checks: std::vec::Vec::new(),
            kind: TypeDefKind::Custom {
                params: ty.params(),
                base: ty.base().to_string(),
                encode: ty.encode(),
                coerce: ty.coerce(),
                cast: ty.cast(),
                kinds,
                operators: ty.operators(),
                operator_signatures: ty.operator_signatures(),
                default: ty.default(),
                enum_values: ty.enum_values().map(Into::into),
                enum_identity: ty.enum_identity(),
            },
        }
    }

    /// Construct a TypeDef from a parsed CREATE DOMAIN statement.
    /// Stores constraints as first-class data for propagation to table CHECK constraints.
    pub(crate) fn from_domain(
        domain_name: &str,
        base_type: &str,
        not_null: bool,
        constraints: &[ast::DomainConstraint],
        default: Option<Box<ast::Expr>>,
        sql: String,
    ) -> Self {
        Self {
            name: domain_name.to_string(),
            key: type_key::TypeKey::parse(domain_name),
            is_builtin: false,
            not_null,
            is_domain: true,
            range_offsets: None,
            accepts_collate: None,
            order: crate::types::Order::Stored,
            is_type_of_conditions: false,
            is_pseudo: false,
            casts_to_numbers_and_booleans: false,
            output: None,
            subscript: None,
            params_optional: false,
            array_element: None,
            sql,
            domain_checks: constraints.to_vec(),
            kind: TypeDefKind::Custom {
                params: std::vec::Vec::new(),
                base: base_type.to_string(),
                encode: None,
                coerce: None,
                // A CAST to a domain converts as the type it is based on.
                cast: None,
                // A domain has the arithmetic of the type it is based on.
                kinds: None,
                operators: std::vec::Vec::new(),
                operator_signatures: std::vec::Vec::new(),
                default,
                enum_values: None,
                enum_identity: None,
            },
        }
    }

    /// Whether this is a built-in type that takes the plain type of its own
    /// name, as the registered `text` takes TEXT. It is the type that a
    /// plain value of that storage class has.
    pub(crate) fn is_storage_class_type(&self) -> bool {
        self.is_builtin && self.value_input_type().eq_ignore_ascii_case(&self.name)
    }

    /// The expected input type for `value` in this custom type.
    /// Looks for a `value` parameter with a type annotation.
    /// Falls back to base type if `value` is not declared.
    pub(crate) fn value_input_type(&self) -> &str {
        for p in self.params() {
            if p.name.eq_ignore_ascii_case("value") {
                return p.ty.as_deref().unwrap_or_else(|| self.base());
            }
        }
        self.base()
    }

    /// The non-value params (user-provided at column declaration time).
    pub(crate) fn user_params(&self) -> impl Iterator<Item = &crate::ast::TypeParam> {
        self.params()
            .iter()
            .filter(|p| !p.name.eq_ignore_ascii_case("value"))
    }

    /// Returns the original SQL used to create this type or domain.
    pub fn to_sql(&self) -> &str {
        &self.sql
    }
}

/// A view the loader met, before it is built: its namespace,
/// its SQL text and its root page.
type StoredView = (NamespaceId, String, i64);

/// The indexes and views that [`Schema::handle_schema_row`] met in the schema
/// rows. They are built after all rows are read, by
/// [`Schema::populate_types_views_then_indices`].
pub struct UnbuiltViewsAndIndexes {
    /// Indexes stored with their CREATE INDEX statement.
    from_sql_indexes: Vec<UnparsedFromSqlIndex>,
    /// Automatic indexes, by table name: index name and root page.
    automatic_indices: HashMap<String, Vec<(String, i64)>>,
    views: UnbuiltViews,
}

impl Default for UnbuiltViewsAndIndexes {
    fn default() -> Self {
        Self {
            from_sql_indexes: crate::alloc::vec![],
            automatic_indices: HashMap::default(),
            views: UnbuiltViews::default(),
        }
    }
}

/// Views met in the schema rows, with the roots of their state tables.
#[derive(Debug, Clone, Default)]
struct UnbuiltViews {
    /// The views, by view key: namespace, SQL and root page.
    view_info: HashMap<String, StoredView>,
    /// DBSP state table root pages: view_name -> dbsp_state_root_page
    dbsp_state_roots: HashMap<String, i64>,
    /// DBSP state table index root pages: view_name -> dbsp_state_index_root_page
    dbsp_state_index_roots: HashMap<String, i64>,
}

/// Phase tracking for async schema loading
#[derive(Default, Debug)]
enum MakeFromBtreePhase {
    #[default]
    Init,
    Rewinding,
    FetchingRecord,
    Advancing,
    /// After the sqlite_schema scan completes we walk each sequence's
    /// backing table to reconstruct its descriptor (start / inc / min /
    /// max / cycle). These two phases drive that scan via the
    /// `cursor` field on the state, yielding `IOResult::IO` on
    /// each cursor I/O — the previous implementation called the
    /// synchronous `populate_sequences(pager)` helper at the EOF of
    /// `FetchingRecord`, which blocked the pager inside an async state
    /// machine (and inside whatever vdbe-level state machine was
    /// driving the schema reparse).
    PopulatingSequencesRewind,
    PopulatingSequencesFetch,
    /// Reading the CREATE TYPE statements stored in the types table, so that
    /// indexes are built from tables whose columns already know their types.
    LoadingTypesStart,
    LoadingTypesRewind,
    LoadingTypesFetch,
    LoadingTypesAdvance,
    /// Building materialized views and indexes, then ending the read.
    BuildingIndexes,
    Done,
}

/// State machine for async schema loading - passed by caller, not stored on Schema
pub struct MakeFromBtreeState {
    phase: MakeFromBtreePhase,
    /// The cursor of the table that the current phase scans: sqlite_schema,
    /// then the backing table of each sequence (the back of
    /// `sequence_sources`), then the types table. A phase drops its cursor
    /// before the next phase opens one, so one cursor is enough. A b-tree
    /// cursor is about 1.5 KiB, and the open state of a database keeps this
    /// state.
    cursor: Option<BTreeCursor>,
    unbuilt: Option<UnbuiltViewsAndIndexes>,
    read_tx_active: bool,
    /// Backing tables left to walk during the
    /// `PopulatingSequencesRewind`/`PopulatingSequencesFetch` phases.
    sequence_sources: Vec<SequenceBackingTableSource>,
    /// CREATE TYPE statements read from the types table.
    type_sqls: Vec<String>,
}

impl Default for MakeFromBtreeState {
    fn default() -> Self {
        Self::new()
    }
}

impl MakeFromBtreeState {
    pub fn new() -> Self {
        Self {
            phase: MakeFromBtreePhase::Init,
            cursor: None,
            unbuilt: None,
            read_tx_active: false,
            sequence_sources: vec![],
            type_sqls: vec![],
        }
    }

    /// Cleanup on error - ensures end_read_tx is called
    fn cleanup(&mut self, pager: &Pager) {
        if self.read_tx_active {
            pager.end_read_tx();
            self.read_tx_active = false;
        }
        self.cursor = None;
        self.unbuilt = None;
    }
}

/// Used to refer to the implicit rowid column in tables without an alias during UPDATE
pub(crate) const ROWID_SENTINEL: usize = usize::MAX;

/// The Position in Table for indexes which are arbitrary expressions (index.expr.is_some())
pub(crate) const EXPR_INDEX_SENTINEL: usize = usize::MAX;

/// Internal table prefixes that should be protected from CREATE/DROP
pub(crate) const RESERVED_TABLE_PREFIXES: [&str; 2] = ["sqlite_", "__turso_internal_"];

/// Check if a table name refers to a system table that should be protected from direct writes
pub fn is_system_table(table_name: &str) -> bool {
    RESERVED_TABLE_PREFIXES
        .iter()
        .any(|prefix| table_name.to_lowercase().starts_with(prefix))
}

/// Whether a relation of kind `kind` named `name` is the user's, as against
/// the engine's. Tables and views named `sqlite_*` or `__turso_internal_*`
/// are the engine's. A sequence may be named `sqlite_*`, since only its
/// backing table could collide with the engine's tables and that has a
/// prefix of its own. The `sqlite_autoindex_*` indexes of a user's table
/// are the user's, as PostgreSQL gives constraint indexes `pg_class` rows.
pub fn is_user_relation_name(kind: RelationKind, name: &str) -> bool {
    match kind {
        RelationKind::Table | RelationKind::View | RelationKind::MaterializedView => {
            !is_system_table(name)
        }
        RelationKind::Sequence | RelationKind::Index => name
            .get(..TURSO_INTERNAL_PREFIX.len())
            .is_none_or(|prefix| !prefix.eq_ignore_ascii_case(TURSO_INTERNAL_PREFIX)),
    }
}

/// Check if a table is one of the internal tables that store a materialized
/// view's state, of any storage version.
pub(crate) fn is_materialized_view_state_table(table_name: &str) -> bool {
    [
        DBSP_METADATA_TABLE_PREFIX,
        DBSP_TABLE_PREFIX,
        DBSP_MULTISET_TABLE_PREFIX,
        DBSP_ARRANGEMENT_TABLE_PREFIX,
    ]
    .iter()
    .any(|prefix| table_name.starts_with(prefix))
}

pub(crate) fn allow_user_dml(table_name: &str) -> bool {
    const NAMES: [&str; 2] = [SCHEMA_TABLE_NAME, SCHEMA_TABLE_NAME_ALT];
    !(NAMES.iter().any(|n| n.eq_ignore_ascii_case(table_name))
        || table_name
            .get(..TURSO_INTERNAL_PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(TURSO_INTERNAL_PREFIX)))
}

// Sequence persistence design
// ===========================
//
// Every sequence — user-created (CREATE SEQUENCE) and implicit
// (AUTOINCREMENT) — is backed by a B-tree table
// `__turso_internal_seq_<name>` with schema (value INTEGER PRIMARY KEY,
// is_called, start, inc, min, max, cycle). The runtime watermark IS the
// disk state: there is no in-memory counter. Every nextval/setval reads
// the current watermark row inside the executing transaction, computes
// the new value, and writes it back — nextval INSERTs a new row;
// setval DELETEs every row then INSERTs one at the requested value.
//
// At commit time the backing table is compacted to one row at MAX(value)
// for ascending sequences or MIN(value) for descending. AUTOINCREMENT
// sequences additionally mirror their watermark into `sqlite_sequence` so
// the high-water mark is readable by SQLite-compatible tools.
//
// In WAL mode and in exclusive MVCC transactions (BEGIN, BEGIN IMMEDIATE),
// the backing-table writes are part of the user's transaction:
//   * Commit → the sequence advance is on disk.
//   * Rollback → the sequence advance is not on disk.
// A value emitted only by rolled-back transactions may be re-emitted by a
// later nextval — there is no allocator state retained outside the
// committed row. This matches SQLite AUTOINCREMENT's behavior and does
// not match PostgreSQL's "permanently burned" semantics; consumers
// needing globally unique ids should pair nextval with an INSERT in the
// same transaction.
//
// Under MVCC outside an exclusive transaction (autocommit and BEGIN
// CONCURRENT), nextval writes the backing table in its own inner
// transaction that commits before nextval returns (see
// `Insn::SequenceBeginInnerTx`). There, a rollback of the user's
// transaction does not undo the sequence advance, as in PostgreSQL.
//
// Cross-process correctness comes for free from the disk-only model:
// under WAL the write lock serializes processes so the next holder
// observes the latest committed watermark.
/// Schema descriptor for a sequence. Pure data — the runtime state lives
/// in the backing table `__turso_internal_seq_<name>` and is read from
/// disk by `Insn::SequenceComputeNext` + surrounding cursor bytecode on
/// every nextval/setval call. See `core/translate/sequence.rs` and the
/// disk-only design notes above.
///
/// `Clone` is implemented so `Arc::make_mut` can in-place edit the `name`
/// field during `ALTER TABLE … RENAME TO …` on an AUTOINCREMENT table —
/// keeping the sequence's identity in sync with the parent table's new
/// name without forcing a schema reparse.
#[derive(Debug, Clone)]
pub struct Sequence {
    pub name: String,
    pub start_value: i64,
    pub increment_by: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cycle: bool,
}

/// Sequences grouped by namespace, each by normalized name.
pub(crate) type SequencesByNamespace = std::vec::Vec<(NamespaceId, HashMap<String, Arc<Sequence>>)>;

impl Sequence {
    pub fn new(
        name: String,
        start: Option<i64>,
        increment: Option<i64>,
        min_value: Option<i64>,
        max_value: Option<i64>,
        cycle: bool,
    ) -> crate::Result<Self> {
        let increment_by = increment.unwrap_or(1);
        if increment_by == 0 {
            return Err(crate::LimboError::ParseError(
                "INCREMENT must not be zero".to_string(),
            ));
        }
        let min_val = min_value.unwrap_or(if increment_by > 0 { 1 } else { i64::MIN });
        let max_val = max_value.unwrap_or(if increment_by > 0 { i64::MAX } else { -1 });
        if min_val >= max_val {
            return Err(crate::LimboError::ParseError(format!(
                "MINVALUE ({min_val}) must be less than MAXVALUE ({max_val})"
            )));
        }
        let start_val = start.unwrap_or(if increment_by > 0 { min_val } else { max_val });
        if start_val < min_val {
            return Err(crate::LimboError::ParseError(format!(
                "START value ({start_val}) cannot be less than MINVALUE ({min_val})"
            )));
        }
        if start_val > max_val {
            return Err(crate::LimboError::ParseError(format!(
                "START value ({start_val}) cannot be greater than MAXVALUE ({max_val})"
            )));
        }
        Ok(Self {
            name,
            start_value: start_val,
            increment_by,
            min_value: min_val,
            max_value: max_val,
            cycle,
        })
    }

    /// The sequence that CREATE TABLE makes for an AUTOINCREMENT column. It
    /// counts up from 1 to `i64::MAX`, and it does not cycle.
    pub(crate) fn autoincrement(name: String) -> Self {
        Self {
            name,
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: i64::MAX,
            cycle: false,
        }
    }
}

/// Type of schema object for conflict checking
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaObjectType {
    Table,
    View,
    Index,
}

/// The dialect of a schema's database. `Debug` prints the dialect's name.
#[derive(Clone)]
struct SchemaDialect(Arc<dyn crate::dialect::Dialect>);

impl std::fmt::Debug for SchemaDialect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.name())
    }
}

/// The objects of one database: the root namespace, which every database
/// has, and the namespaces stored in it, each with its own objects.
#[derive(Debug)]
pub struct Schema {
    /// The namespaces, boxed: a map keeps room for more entries than it
    /// holds, and most schemas have only the root namespace.
    namespaces: HashMap<NamespaceId, Box<NamespaceSchema>>,
    #[cfg(feature = "conn_raw_api")]
    pub(crate) table_names_by_root_page: HashMap<i64, String>,
    pub schema_version: u32,
    /// Statistics collected via ANALYZE for regular B-tree tables and indexes.
    pub analyze_stats: AnalyzeStats,

    /// Root pages of tables/indexes that have been dropped but not yet checkpointed.
    /// In MVCC mode, when a table is dropped, the btree pages are not freed until checkpoint.
    /// integrity_check needs to know about these pages to avoid false positives about "page never used".
    pub dropped_root_pages: HashSet<i64>,

    /// Custom type registry, loaded from sqlite_turso_types
    type_registry: type_registry::TypeRegistry,

    /// Whether the database was opened with custom types enabled. Without
    /// them, a schema that uses custom types is refused when it is loaded.
    custom_types_enabled: bool,

    /// Whether the schema rows may hold the objects of namespaces
    /// under their mangled names, as the dialect of the database says.
    supports_namespaces: bool,

    /// The namespaces of a database that stores no namespaces yet, as the
    /// dialect of the database says.
    default_namespaces: &'static [(NamespaceId, &'static str)],

    /// The rules that say when two names in the schema are the same name,
    /// as the dialect of the database says.
    ident_rules: &'static dyn IdentRules,

    /// Whether the names of the namespaces are loaded. They come from the
    /// table that the catalog of the dialect stores them in, which is read
    /// after the schema rows.
    namespace_names_loaded: bool,

    /// The largest [BTreeTable::schema_order] that a table of this schema got.
    last_table_schema_order: u64,

    /// The order of the keys that [Schema::resolved_fks_referencing] returns,
    /// as the dialect of the database says.
    foreign_key_order: ForeignKeyOrder,

    /// Decides how a foreign key compares the values of two key columns, as
    /// the dialect of the database says.
    foreign_key_comparison_lookup: ForeignKeyComparisonLookup,

    /// The dialect of the database. [crate::Database] sets it on each schema that it creates.
    /// The schema reads only the typer of its typed columns from it ([Schema::typer]).
    dialect: Option<SchemaDialect>,

    /// The views met before the names of the namespaces were
    /// loaded, built once they are. A view body names tables by their
    /// namespace, so a view cannot be built until the names are known.
    /// Boxed because few schemas have such views, and each database and
    /// each copy of its schema keeps this field.
    pending_views: Option<Box<UnbuiltViews>>,

    /// What the dialect loaded from its own tables, such as the classes and
    /// roles of the PostgreSQL frontend. The steps of
    /// [`crate::Catalog::load_steps`] put it here, and core never looks
    /// inside. None when the dialect loads nothing. Copies of the schema
    /// share it.
    pub dialect_schema: Option<Arc<dyn std::any::Any + Send + Sync>>,

    /// The ranks of the enum types of the database. Every schema of one
    /// database shares them, so an order that an index was made with stays
    /// right when a schema is replaced.
    enum_ranks: Arc<crate::type_ordering::EnumRanks>,
}

/// What kind of relation a schema object is, for the relations that
/// [`Schema::user_relations`] lists. The parser defines it, because
/// `ALTER ... OWNER TO` names a kind.
pub use crate::ast::RelationKind;

/// The objects of one namespace, by name.
#[derive(Debug, Default)]
struct NamespaceSchema {
    /// The name of a namespace. The root namespace has none: it is
    /// named by its database.
    name: Option<String>,
    tables: HashMap<Arc<str>, Arc<Table>>,

    views: ViewsMap,
    /// The names of `views` in the order in which they were added. The schema
    /// load of a SQLite database adds the views in the order of their rows in
    /// sqlite_schema, and CREATE VIEW adds a view at the end. ALTER TABLE
    /// tests the views in this order, as SQLite does, so the error names the
    /// same view.
    view_order: VecDeque<String>,

    /// table_name to list of triggers
    triggers: HashMap<String, VecDeque<Arc<Trigger>>>,

    /// The indexes, by table and by name.
    indexes: indexes::NamespaceIndexes,

    /// The maps of the materialized views and of the views that the schema
    /// cannot build. None until the first insert: see [ViewMaps].
    view_maps: Option<Box<ViewMaps>>,

    /// Named sequences (CREATE SEQUENCE)
    sequences: HashMap<String, Arc<Sequence>>,
}

/// The maps of a namespace that only materialized views, and views that the
/// schema cannot build, fill. Most namespaces have none of these views, and
/// each namespace of each copy of a schema has the maps, so a namespace makes
/// them at the first insert. Until then, [NO_VIEW_MAPS] stands for them.
#[derive(Debug, Default)]
struct ViewMaps {
    /// The materialized views, by name, with the definitions that
    /// the compiled incremental view maintenance programs use. Each one is
    /// also in `tables`.
    incremental_views: HashMap<String, Arc<Mutex<IncrementalView>>>,

    /// Mapping from table names to the materialized views that depend on them
    table_to_materialized_views: HashMap<String, Vec<String>>,

    /// Track views that exist but have incompatible versions
    incompatible_views: HashSet<String>,
    /// Main btree roots for incompatible materialized views. Their logical
    /// descriptors cannot be loaded, but DROP VIEW must still destroy their
    /// storage so the documented recreate path remains possible.
    incompatible_materialized_view_roots: HashMap<String, i64>,

    /// View rows in sqlite_schema whose stored SQL failed to parse (e.g.
    /// older versions wrote view column lists without identifier quoting).
    /// The rows are tolerated at load time so the database stays usable;
    /// tracking the names lets DROP VIEW remove them.
    broken_views: HashSet<String>,
}

/// The view maps of a namespace that has none of these views.
static NO_VIEW_MAPS: ViewMaps = ViewMaps {
    incremental_views: HashMap::with_hasher(rustc_hash::FxBuildHasher),
    table_to_materialized_views: HashMap::with_hasher(rustc_hash::FxBuildHasher),
    incompatible_views: HashSet::with_hasher(rustc_hash::FxBuildHasher),
    incompatible_materialized_view_roots: HashMap::with_hasher(rustc_hash::FxBuildHasher),
    broken_views: HashSet::with_hasher(rustc_hash::FxBuildHasher),
};

impl Default for Schema {
    fn default() -> Self {
        Self::new()
    }
}

/// Builds the schema that a database has before any of its objects are read
/// from the file. A dialect puts its catalog tables and built-in types in it.
pub struct SchemaBuilder {
    schema: Schema,
}

impl SchemaBuilder {
    /// Starts from a schema that has only the `sqlite_schema` table.
    pub fn new() -> crate::Result<Self> {
        let mut root = NamespaceSchema::default();
        #[cfg(feature = "conn_raw_api")]
        let mut table_names_by_root_page = HashMap::default();
        let (name, table) = shared_schema_table()?;
        root.tables.insert(Arc::clone(name), Arc::clone(table));
        #[cfg(feature = "conn_raw_api")]
        table_names_by_root_page.insert(1, SCHEMA_TABLE_NAME.to_string());
        let mut namespaces = HashMap::default();
        namespaces.insert(NamespaceId::ROOT, Box::new(root));
        Ok(Self {
            schema: Schema {
                namespaces,
                #[cfg(feature = "conn_raw_api")]
                table_names_by_root_page,
                schema_version: 0,
                analyze_stats: AnalyzeStats::default(),
                dropped_root_pages: HashSet::default(),
                type_registry: type_registry::TypeRegistry::default(),
                custom_types_enabled: false,
                supports_namespaces: false,
                default_namespaces: &[],
                ident_rules: SqliteIdentRules::get(),
                namespace_names_loaded: true,
                last_table_schema_order: 0,
                foreign_key_order: ForeignKeyOrder::NewestFirst,
                foreign_key_comparison_lookup: |_, _, _| ForeignKeyComparison::StoredValues,
                dialect: None,
                pending_views: None,
                dialect_schema: None,
                enum_ranks: Arc::default(),
            },
        })
    }

    /// Whether the schema loads the types made by CREATE TYPE.
    fn custom_types(mut self, enabled: bool) -> Self {
        self.schema.custom_types_enabled = enabled;
        self
    }

    /// The rules that say when two names in the schema are the same name.
    pub(crate) fn ident_rules(mut self, rules: &'static dyn IdentRules) -> Self {
        self.schema.ident_rules = rules;
        self.schema.analyze_stats = AnalyzeStats::new(rules);
        self
    }

    /// Whether the schema has namespaces besides the root.
    pub(crate) fn supports_namespaces(mut self, supported: bool) -> Self {
        self.schema.supports_namespaces = supported;
        self.schema.namespace_names_loaded = !supported;
        self
    }

    /// The namespaces that a new database has, with their ids.
    pub(crate) fn default_namespaces(
        mut self,
        namespaces: &'static [(NamespaceId, &'static str)],
    ) -> Self {
        self.schema.default_namespaces = namespaces;
        self
    }

    /// The order in which the foreign keys that reference a row apply to it.
    pub(crate) fn foreign_key_order(mut self, order: ForeignKeyOrder) -> Self {
        self.schema.foreign_key_order = order;
        self
    }

    /// Sets the lookup that decides how a foreign key compares the values of
    /// two key columns.
    pub(crate) fn foreign_key_comparison_lookup(
        mut self,
        lookup: ForeignKeyComparisonLookup,
    ) -> Self {
        self.schema.foreign_key_comparison_lookup = lookup;
        self
    }

    /// Adds the built-in type `ty` under its name and its aliases. It
    /// replaces a type that already has one of these names, so a dialect can
    /// define a built-in type differently from core. Every other name of a
    /// replaced type then names `ty` too: a dialect that defines `boolean`
    /// also defines `bool`, which core registered as an alias of its own
    /// `boolean`. A schema has at most one type of conditions.
    pub fn builtin_type(mut self, ty: &dyn crate::types::Type) -> crate::Result<Self> {
        let type_def = Arc::new(TypeDef::builtin(ty)?);
        for name in std::iter::once(ty.name()).chain(ty.aliases().iter().copied()) {
            let Some(replaced) = self.schema.type_registry.builtin_get(&name.to_lowercase()) else {
                continue;
            };
            let replaced = Arc::clone(replaced);
            for registered in self.schema.type_registry.builtin_values_mut() {
                if Arc::ptr_eq(registered, &replaced) {
                    *registered = Arc::clone(&type_def);
                }
            }
        }
        if type_def.is_type_of_conditions {
            let other = self.schema.type_registry.values().find(|registered| {
                registered.is_type_of_conditions && !Arc::ptr_eq(registered, &type_def)
            });
            if let Some(other) = other {
                return Err(crate::LimboError::InternalError(format!(
                    "built-in types {} and {} are both the type of conditions",
                    other.name, type_def.name
                )));
            }
        }
        for alias in ty.aliases() {
            self = self.type_def(alias, Arc::clone(&type_def));
        }
        Ok(self.type_def(ty.name(), type_def))
    }

    /// Adds the type `type_def` under `name`. A type can have several names.
    fn type_def(mut self, name: &str, type_def: Arc<TypeDef>) -> Self {
        self.schema
            .type_registry
            .insert_builtin(name.to_lowercase(), type_def);
        self
    }

    /// Makes room for `additional` more tables in the root namespace, so that
    /// the map of its tables does not grow again for each of them.
    fn reserve_tables(mut self, additional: usize) -> Self {
        self.schema
            .namespace_mut(NamespaceId::ROOT)
            .tables
            .reserve(additional);
        self
    }

    /// Adds `table` to the root namespace under `name`.
    pub fn table(mut self, name: impl Into<Arc<str>>, table: Arc<Table>) -> Self {
        self.schema.insert_table(NamespaceId::ROOT, name, table);
        self
    }

    /// Adds the virtual table `table` to the root namespace.
    fn internal_vtab<T>(mut self, table: T) -> crate::Result<Self>
    where
        T: crate::vtab::InternalVirtualTable + 'static,
    {
        self.schema.register_internal_vtab(table)?;
        Ok(self)
    }

    pub fn build(self) -> Schema {
        self.schema
    }
}

/// What kind of number a type's values are in a RANGE frame, which decides
/// the offsets a frame over them may have, as PostgreSQL's `in_range`
/// functions do. The same kind says which frames a value of the type may be
/// the offset of. Only number types take an offset: in PostgreSQL date, time
/// and timestamp take an interval, which Turso does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeOffsets {
    /// Not a number: `RANGE BETWEEN 1 PRECEDING` over a date is an error, and
    /// so is a date offset.
    None,
    /// An integer type, such as smallint or bigint. It takes integer offsets.
    Integer,
    /// numeric. It takes integer and numeric offsets.
    Numeric,
}

impl RangeOffsets {
    /// Whether a frame over values of this kind may have an offset of kind
    /// `offset`.
    pub(crate) fn takes(self, offset: RangeOffsets) -> bool {
        matches!(
            (self, offset),
            (RangeOffsets::Integer, RangeOffsets::Integer)
                | (
                    RangeOffsets::Numeric,
                    RangeOffsets::Integer | RangeOffsets::Numeric
                )
        )
    }
}

impl Schema {
    /// The key of the table that `name` names. It borrows `name` when `name`
    /// is already a key, which is the usual case, so that a lookup does not
    /// allocate.
    fn normalize_table_lookup_name<'a>(&self, name: &'a str) -> Cow<'a, str> {
        let name = self.ident_rules.key(name);
        if name.eq(SCHEMA_TABLE_NAME_ALT)
            || name.eq(TEMP_SCHEMA_TABLE_NAME)
            || name.eq(TEMP_SCHEMA_TABLE_NAME_ALT)
        {
            Cow::Borrowed(SCHEMA_TABLE_NAME)
        } else {
            name
        }
    }

    /// A schema that has only the `sqlite_schema` table. The schema of a
    /// database comes from [`crate::dialect::Dialect::new_schema`].
    pub fn new() -> Self {
        SchemaBuilder::new()
            .expect("failed to allocate an empty schema")
            .custom_types(true)
            .build()
    }

    /// The ranks of the enum types of the database.
    pub(crate) fn enum_ranks(&self) -> &Arc<crate::type_ordering::EnumRanks> {
        &self.enum_ranks
    }

    /// Makes the schema share `enum_ranks` with the other schemas of its
    /// database.
    pub(crate) fn set_enum_ranks(&mut self, enum_ranks: Arc<crate::type_ordering::EnumRanks>) {
        self.enum_ranks = enum_ranks;
    }

    /// Sets the dialect of the database that the schema belongs to.
    pub(crate) fn set_dialect(&mut self, dialect: Arc<dyn crate::dialect::Dialect>) {
        self.dialect = Some(SchemaDialect(dialect));
    }

    /// The typer of the schema's typed columns, or None when the dialect has no typer.
    /// Example: a foreign key from an int4 column to an int8 key gets its comparison from it.
    fn typer(&self) -> Option<&dyn crate::dialect::DialectTyper> {
        self.dialect.as_ref()?.0.typer(Some(self))
    }

    /// The ids of the namespaces of the schema.
    pub fn namespace_ids(&self) -> impl Iterator<Item = NamespaceId> + '_ {
        self.namespaces.keys().copied()
    }

    pub fn has_namespace(&self, id: NamespaceId) -> bool {
        self.namespaces.contains_key(&id)
    }

    /// Adds the empty namespace `id` called `name`, which must not be
    /// the root and must not exist yet.
    pub fn add_namespace(&mut self, id: NamespaceId, name: &str) {
        turso_assert!(!id.is_root(), "the root namespace always exists");
        let previous = self.namespaces.insert(
            id,
            Box::new(NamespaceSchema {
                name: Some(name.to_string()),
                ..NamespaceSchema::default()
            }),
        );
        turso_assert!(previous.is_none(), "namespace already exists", { "id": id.as_u32() });
    }

    /// Removes namespace `id` with all its objects. The root cannot be
    /// removed.
    pub fn remove_namespace(&mut self, id: NamespaceId) -> bool {
        turso_assert!(!id.is_root(), "the root namespace always exists");
        self.namespaces.remove(&id).is_some()
    }

    /// The namespaces of the schema, with their names: the ones
    /// that the catalog of the dialect stores.
    pub fn namespaces(&self) -> impl Iterator<Item = (NamespaceId, &str)> {
        self.namespaces
            .iter()
            .filter_map(|(id, objects)| Some((*id, objects.name.as_deref()?)))
    }

    /// The name of namespace `id`. None for the root and for a
    /// namespace that has objects but that the catalog does not store.
    pub fn namespace_name(&self, id: NamespaceId) -> Option<&str> {
        self.namespaces.get(&id)?.name.as_deref()
    }

    /// The id of the namespace called `name`.
    pub fn namespace_named(&self, name: &str) -> Option<NamespaceId> {
        self.namespaces()
            .find(|(_, namespace_name)| *namespace_name == name)
            .map(|(id, _)| id)
    }

    /// The namespace and name of the object whose mangled name is
    /// `mangled`, decoded only when the schema supports namespaces.
    pub fn demangle_name<'a>(&self, mangled: &'a str) -> (NamespaceId, &'a str) {
        demangle_name(self.supports_namespaces, mangled)
    }

    /// Makes sure namespace `id` exists before an object stored under it is
    /// added, since the schema rows of a namespace's objects are read
    /// before the names of the namespaces.
    fn add_namespace_of_object(&mut self, id: NamespaceId) {
        self.namespaces.entry(id).or_default();
    }

    /// Records the names of the default namespaces and of the namespaces
    /// of the `(id, name)` rows that the catalog of the dialect stores, and
    /// builds the materialized views that waited for them. `dropped` has
    /// the ids of the default namespaces that the catalog records as
    /// dropped: they get no name. A schema that does not support namespaces
    /// has none.
    pub fn load_namespace_names(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        dropped: &[NamespaceId],
        rows: &[(i64, String)],
    ) -> Result<()> {
        if !self.supports_namespaces {
            return Ok(());
        }
        for (id, name) in self.default_namespaces {
            if !dropped.contains(id) {
                self.name_namespace(*id, name);
            }
        }
        for (id, name) in rows {
            let id = u32::try_from(*id)
                .ok()
                .filter(|id| *id != 0)
                .ok_or_else(|| {
                    LimboError::Corrupt(format!(
                        "the stored namespace '{name}' has an invalid id: {id}"
                    ))
                })?;
            self.name_namespace(NamespaceId::new(id), name);
        }
        self.namespace_names_loaded = true;
        if let Some(pending) = self.pending_views.take() {
            self.populate_views(dialect, *pending)?;
        }
        Ok(())
    }

    /// The rules that say when two names in the schema are the same name.
    pub fn ident_rules(&self) -> &'static dyn IdentRules {
        self.ident_rules
    }

    /// Whether the schema rows may hold the objects of namespaces, as the
    /// dialect of the database says.
    pub fn supports_namespaces(&self) -> bool {
        self.supports_namespaces
    }

    /// Whether the names of the namespaces are loaded.
    pub fn namespace_names_loaded(&self) -> bool {
        self.namespace_names_loaded
    }

    /// Records that the namespace `id` is called `name`.
    pub(crate) fn name_namespace(&mut self, id: NamespaceId, name: &str) {
        self.namespaces.entry(id).or_default().name = Some(name.to_string());
    }

    /// Forgets the name of namespace `id` when its row is deleted from the
    /// namespaces table. Its objects, if any are left, stay until they are removed.
    pub(crate) fn unname_namespace(&mut self, id: NamespaceId) {
        if let Some(objects) = self.namespaces.get_mut(&id) {
            objects.name = None;
        }
    }

    /// The relations a user made: every user table, view, materialized
    /// view, sequence and index, in every namespace. Engine tables
    /// (`sqlite_*`, `__turso_internal_*`), virtual tables and their indexes
    /// are not among them; the automatic `sqlite_autoindex_*` indexes of
    /// user tables are.
    pub fn user_relations(&self) -> Vec<(NamespaceId, String, RelationKind)> {
        let mut relations = vec![];
        for (namespace, objects) in &self.namespaces {
            for (name, table) in &objects.tables {
                let kind = if objects.view_maps().incremental_views.contains_key(&**name) {
                    RelationKind::MaterializedView
                } else {
                    RelationKind::Table
                };
                if !is_user_relation_name(kind, name) || table.btree().is_none() {
                    continue;
                }
                relations.push((*namespace, name.to_string(), kind));
            }
            for name in objects.views.keys() {
                if !is_user_relation_name(RelationKind::View, name) {
                    continue;
                }
                relations.push((*namespace, name.clone(), RelationKind::View));
            }
            for name in objects.sequences.keys() {
                if !is_user_relation_name(RelationKind::Sequence, name) {
                    continue;
                }
                relations.push((*namespace, name.clone(), RelationKind::Sequence));
            }
            for (table_name, indexes) in objects.indexes.by_table() {
                if !is_user_relation_name(RelationKind::Table, table_name) {
                    continue;
                }
                for index in indexes {
                    if !is_user_relation_name(RelationKind::Index, index.name.as_str())
                        || index.is_backing_btree_index()
                    {
                        continue;
                    }
                    relations.push((
                        *namespace,
                        // The name that code looks the index up by, as for
                        // the other relations.
                        index.name.key(),
                        RelationKind::Index,
                    ));
                }
            }
        }
        relations
    }

    /// What kind of relation `name` of `namespace` is, whichever kind has
    /// the name: a materialized view before its backing table, then a
    /// table, view, sequence or index. None when no relation has it.
    pub fn relation_kind(&self, namespace: NamespaceId, name: &str) -> Option<RelationKind> {
        if self.is_materialized_view(namespace, name) {
            Some(RelationKind::MaterializedView)
        } else if self.get_table(namespace, name).is_some() {
            Some(RelationKind::Table)
        } else if self.get_view(namespace, name).is_some() {
            Some(RelationKind::View)
        } else if self.get_sequence(namespace, name).is_some() {
            Some(RelationKind::Sequence)
        } else if self.get_index_by_name(namespace, name).is_some() {
            Some(RelationKind::Index)
        } else {
            None
        }
    }

    pub fn tables(&self, namespace: NamespaceId) -> impl Iterator<Item = &Arc<Table>> {
        self.namespace(namespace).tables.values()
    }

    /// The tables of every namespace of the schema.
    pub fn all_tables(&self) -> impl Iterator<Item = &Arc<Table>> {
        self.namespaces
            .values()
            .flat_map(|objects| objects.tables.values())
    }

    /// The tables of every namespace of the schema, to change, with the
    /// namespace and lookup name of each.
    pub fn all_tables_mut(&mut self) -> impl Iterator<Item = (NamespaceId, &str, &mut Arc<Table>)> {
        self.namespaces.iter_mut().flat_map(|(namespace, objects)| {
            objects
                .tables
                .iter_mut()
                .map(move |(name, table)| (*namespace, &**name, table))
        })
    }

    /// The indexes of every namespace of the schema, backing B-tree indexes
    /// included.
    pub fn all_indexes(&self) -> impl Iterator<Item = &Arc<Index>> {
        self.namespaces
            .values()
            .flat_map(|objects| objects.indexes.by_table().values().flatten())
    }

    /// The indexes of every namespace of the schema, to change.
    pub(crate) fn all_indexes_mut(&mut self) -> impl Iterator<Item = &mut Arc<Index>> {
        self.namespaces
            .values_mut()
            .flat_map(|objects| objects.indexes.all_mut())
    }

    /// The sequences of every namespace of the schema, with the namespace
    /// each is in.
    pub(crate) fn all_sequences(&self) -> impl Iterator<Item = (NamespaceId, &Arc<Sequence>)> {
        self.namespaces.iter().flat_map(|(namespace, objects)| {
            objects
                .sequences
                .values()
                .map(move |sequence| (*namespace, sequence))
        })
    }

    pub(crate) fn table_names(&self, namespace: NamespaceId) -> impl Iterator<Item = &str> {
        self.namespace(namespace).tables.keys().map(|name| &**name)
    }

    pub fn tables_mut(
        &mut self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = (&str, &mut Arc<Table>)> {
        self.namespace_mut(namespace)
            .tables
            .iter_mut()
            .map(|(name, table)| (&**name, table))
    }

    pub fn has_table(&self, namespace: NamespaceId, name: &str) -> bool {
        self.namespace(namespace).tables.contains_key(name)
    }

    pub fn table_mut(&mut self, namespace: NamespaceId, name: &str) -> Option<&mut Arc<Table>> {
        let name = self.normalize_table_lookup_name(name);
        self.namespace_mut(namespace).tables.get_mut(&*name)
    }

    /// Puts `table` in the namespace under `name`, replacing a table of
    /// that name.
    pub(crate) fn insert_table(
        &mut self,
        namespace: NamespaceId,
        name: impl Into<Arc<str>>,
        table: Arc<Table>,
    ) {
        self.namespace_mut(namespace)
            .tables
            .insert(name.into(), table);
    }

    /// Takes the table named `name` out of the namespace.
    pub(crate) fn take_table(&mut self, namespace: NamespaceId, name: &str) -> Option<Arc<Table>> {
        let name = normalize_ident(self.ident_rules, name);
        self.namespace_mut(namespace).tables.remove(name.as_str())
    }

    /// The views of the namespace, as the names they are looked up by and the views.
    pub fn views(&self, namespace: NamespaceId) -> impl Iterator<Item = (&str, &Arc<View>)> {
        let objects = self.namespace(namespace);
        turso_debug_assert!(
            objects.view_order.len() == objects.views.len(),
            "view_order has each view once"
        );
        objects.view_order.iter().map(|name| {
            let view = objects
                .views
                .get(name)
                .expect("each name in view_order is in views");
            (name.as_str(), view)
        })
    }

    pub(crate) fn view_mut(
        &mut self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<&mut Arc<View>> {
        let name = normalize_ident(self.ident_rules, name);
        self.namespace_mut(namespace).views.get_mut(&name)
    }

    pub(crate) fn is_incompatible_view(&self, namespace: NamespaceId, name: &str) -> bool {
        self.namespace(namespace)
            .view_maps()
            .incompatible_views
            .contains(&normalize_ident(self.ident_rules, name))
    }

    pub(crate) fn is_broken_view(&self, namespace: NamespaceId, name: &str) -> bool {
        self.namespace(namespace)
            .view_maps()
            .broken_views
            .contains(name)
    }

    /// The name of a B-tree table as the CREATE TABLE statement wrote it,
    /// with the prefix of its namespace. `row_name` is the normalized form
    /// of that name. None when the schema has no such table.
    pub(crate) fn written_table_row_name(&self, row_name: &str) -> Option<String> {
        let (namespace, name) = self.demangle_name(row_name);
        let table = self.get_btree_table(namespace, name)?;
        Some(mangle_name(namespace, table.name.as_str()))
    }

    pub(crate) fn remove_broken_view(&mut self, namespace: NamespaceId, name: &str) -> bool {
        self.namespace_mut(namespace)
            .view_maps
            .as_deref_mut()
            .is_some_and(|maps| maps.broken_views.remove(name))
    }

    /// The root pages of the materialized views of the namespace that were
    /// written by an incompatible storage version.
    pub(crate) fn incompatible_materialized_view_roots(
        &self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = i64> + '_ {
        self.namespace(namespace)
            .view_maps()
            .incompatible_materialized_view_roots
            .values()
            .copied()
    }

    /// Whether any table of any namespace feeds a materialized view.
    pub fn has_materialized_views(&self) -> bool {
        self.namespaces
            .values()
            .any(|objects| !objects.view_maps().table_to_materialized_views.is_empty())
    }

    /// The namespace and definition of the B-tree table called `name`
    /// whose root page is `root_page`, in whichever namespace it is. With
    /// a root page of 0 the table is the one of that name, if exactly one
    /// namespace has it.
    pub(crate) fn btree_table_with_root(
        &self,
        name: &str,
        root_page: i64,
    ) -> Option<(NamespaceId, Arc<BTreeTable>)> {
        let name = normalize_ident(self.ident_rules, name);
        let mut found = None;
        for (namespace, objects) in &self.namespaces {
            let Some(table) = objects
                .tables
                .get(name.as_str())
                .and_then(|table| table.btree())
            else {
                continue;
            };
            if root_page != 0 && table.root_page != root_page {
                continue;
            }
            if found.is_some() {
                return None;
            }
            found = Some((*namespace, table));
        }
        found
    }

    /// Every index of the namespace, backing B-tree indexes included.
    pub fn indexes(&self, namespace: NamespaceId) -> impl Iterator<Item = &Arc<Index>> {
        self.namespace(namespace)
            .indexes
            .by_table()
            .values()
            .flatten()
    }

    /// The indexes stored for `table_name`, backing B-tree indexes included.
    /// `table_name` is the stored name; it is not normalized.
    pub fn indices_including_backing(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> impl Iterator<Item = &Arc<Index>> {
        self.namespace(namespace)
            .indexes
            .by_table()
            .get(table_name)
            .map(|v| v.iter())
            .unwrap_or_default()
    }

    /// Takes every index of `table_name` out of the namespace.
    pub(crate) fn take_indices(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Option<VecDeque<Arc<Index>>> {
        let name = normalize_ident(self.ident_rules, table_name);
        self.namespace_mut(namespace).indexes.take_table(&name)
    }

    /// Puts `indexes` in the namespace as the indexes of `table_name`.
    pub(crate) fn insert_indices(
        &mut self,
        namespace: NamespaceId,
        table_name: String,
        indexes: VecDeque<Arc<Index>>,
    ) {
        self.namespace_mut(namespace)
            .indexes
            .insert_table(table_name, indexes);
    }

    pub(crate) fn triggers(&self, namespace: NamespaceId) -> impl Iterator<Item = &Arc<Trigger>> {
        self.namespace(namespace).triggers.values().flatten()
    }

    pub(crate) fn triggers_mut(
        &mut self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = &mut Arc<Trigger>> {
        self.namespace_mut(namespace)
            .triggers
            .values_mut()
            .flatten()
    }

    pub(crate) fn trigger_mut(
        &mut self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<&mut Arc<Trigger>> {
        self.triggers_mut(namespace)
            .find(|trigger| trigger.name == name)
    }

    /// Takes every trigger of `table_name` out of the namespace.
    pub(crate) fn take_triggers(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Option<VecDeque<Arc<Trigger>>> {
        let name = normalize_ident(self.ident_rules, table_name);
        self.namespace_mut(namespace).triggers.remove(&name)
    }

    /// Replaces the triggers of `table_name` with `triggers`.
    pub(crate) fn insert_triggers(
        &mut self,
        namespace: NamespaceId,
        table_name: String,
        triggers: VecDeque<Arc<Trigger>>,
    ) {
        self.namespace_mut(namespace)
            .triggers
            .insert(table_name, triggers);
    }

    /// Adds `triggers` after the triggers `table_name` already has.
    pub(crate) fn append_triggers(
        &mut self,
        namespace: NamespaceId,
        table_name: String,
        triggers: VecDeque<Arc<Trigger>>,
    ) {
        self.namespace_mut(namespace)
            .triggers
            .entry(table_name)
            .or_default()
            .extend(triggers);
    }

    pub fn sequences(&self, namespace: NamespaceId) -> impl Iterator<Item = &Arc<Sequence>> {
        self.namespace(namespace).sequences.values()
    }

    /// The sequences of the namespace by their normalized name.
    pub fn sequences_by_name(&self, namespace: NamespaceId) -> &HashMap<String, Arc<Sequence>> {
        &self.namespace(namespace).sequences
    }

    /// The sequences of every namespace that has any, by namespace and normalized name.
    pub(crate) fn sequences_by_namespace(&self) -> SequencesByNamespace {
        self.namespaces
            .iter()
            .filter(|(_, objects)| !objects.sequences.is_empty())
            .map(|(namespace, objects)| (*namespace, objects.sequences.clone()))
            .collect()
    }

    /// Replaces the sequences of each namespace in `sequences`.
    fn set_sequences_by_namespace(&mut self, sequences: SequencesByNamespace) {
        for (namespace, sequences) in sequences {
            self.add_namespace_of_object(namespace);
            self.namespace_mut(namespace).sequences = sequences;
        }
    }

    pub(crate) fn add_sequence(&mut self, namespace: NamespaceId, sequence: Sequence) {
        let name = normalize_ident(self.ident_rules, &sequence.name);
        self.namespace_mut(namespace)
            .sequences
            .insert(name, Arc::new(sequence));
    }

    /// Puts `sequence`, read from the backing table of the sequence stored
    /// as `mangled_name`, in the namespace the mangled name says.
    pub(crate) fn insert_sequence_under_mangled_name(
        &mut self,
        mangled_name: &str,
        sequence: Arc<Sequence>,
    ) {
        let (namespace, name) = self.demangle_name(mangled_name);
        self.add_namespace_of_object(namespace);
        self.namespace_mut(namespace)
            .sequences
            .insert(name.to_string(), sequence);
    }

    /// Takes the sequence named `name` out of the namespace.
    pub(crate) fn take_sequence(
        &mut self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<Arc<Sequence>> {
        let name = normalize_ident(self.ident_rules, name);
        self.namespace_mut(namespace).sequences.remove(&name)
    }

    /// Puts `sequence` in the namespace under `name`.
    pub(crate) fn insert_sequence(
        &mut self,
        namespace: NamespaceId,
        name: String,
        sequence: Arc<Sequence>,
    ) {
        self.namespace_mut(namespace)
            .sequences
            .insert(name, sequence);
    }

    /// Add an `InternalVirtualTable` to the schema's catalog. The wrapped
    /// table appears under the name returned by its `name()` method and is
    /// queryable like any other table. Returns the name actually inserted.
    ///
    /// Intended for callers that want to surface state as a queryable table
    /// without going through `CREATE VIRTUAL TABLE` — for example, extensions
    /// that contribute metadata tables or alternative-dialect catalogs.
    pub(crate) fn register_internal_vtab<T>(&mut self, table: T) -> crate::Result<String>
    where
        T: crate::vtab::InternalVirtualTable + 'static,
    {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(NamespaceId::ROOT);
        let vtab = crate::vtab::VirtualTable::wrap_internal_table(table, rules)?;
        let name = vtab.name.clone();
        let lookup_name = normalize_ident(rules, &name);
        objects
            .tables
            .insert(lookup_name.into(), Arc::new(Table::Virtual(vtab)));
        Ok(name)
    }

    /// Look up a custom type definition by name.
    /// Custom types are only valid on STRICT tables; pass `is_strict` from the
    /// owning table so that non-STRICT tables never resolve a custom type.
    pub fn get_type_def(&self, type_name: &str, is_strict: bool) -> Option<&Arc<TypeDef>> {
        if !is_strict {
            return None;
        }
        self.type_registry.get(&type_registry_key(type_name))
    }

    /// The order values of `type_def` compare in. A domain has the order of
    /// the type it is based on.
    pub(crate) fn type_ordering(&self, type_def: &TypeDef) -> Option<TypeOrdering> {
        if !type_def.is_domain {
            return type_def.ordering();
        }
        self.resolve_type_unchecked(&type_def.name)
            .ok()??
            .ordering()
    }

    /// Whether ORDER BY and CREATE INDEX accept values of `type_def`. A domain
    /// is as sortable as its base type.
    pub(crate) fn type_is_sortable(&self, type_def: &TypeDef) -> bool {
        if !type_def.is_domain {
            return type_def.is_sortable();
        }
        self.resolve_type_unchecked(&type_def.name)
            .ok()
            .flatten()
            .and_then(|resolved| resolved.base_type().cloned())
            .map_or_else(|| type_def.is_sortable(), |base| base.is_sortable())
    }

    /// Whether `type_def` is an enum type, or a domain over one.
    pub(crate) fn type_is_enum(&self, type_def: &TypeDef) -> bool {
        if !type_def.is_domain {
            return type_def.enum_values().is_some();
        }
        self.resolve_type_unchecked(&type_def.name)
            .ok()
            .flatten()
            .and_then(|resolved| resolved.base_type().cloned())
            .is_some_and(|base| base.enum_values().is_some())
    }

    /// Whether values of `type_def` take a COLLATE. See
    /// [ResolvedType::accepts_collate].
    pub(crate) fn type_accepts_collate(&self, type_def: &TypeDef) -> crate::Result<bool> {
        if let Some(accepts_collate) = type_def.accepts_collate {
            return Ok(accepts_collate);
        }
        let resolved = self
            .resolve_type_unchecked(&type_def.name)?
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "type {} is not registered",
                    type_def.display_name()
                ))
            })?;
        Ok(resolved.accepts_collate())
    }

    /// Fails when `element_type` is neither a STRICT type nor a custom type,
    /// or when it has its own order, as numeric does. Array elements compare
    /// by their stored form, which does not sort in the type's order. An enum
    /// is allowed: its array elements compare as their ids do, as integers.
    pub(crate) fn check_array_element_type(&self, element_type: &str) -> crate::Result<()> {
        let Some(type_def) = self.get_type_def_unchecked(element_type) else {
            return match StrictType::named(element_type) {
                Some(StrictType::Stores(_) | StrictType::Any) => Ok(()),
                None => crate::bail_parse_error!(
                    "unknown datatype for array elements: \"{}\"",
                    element_type
                ),
            };
        };
        if self.type_ordering(type_def).is_some() && !self.type_is_enum(type_def) {
            crate::bail_parse_error!(
                "arrays of type {} are not supported, because their elements would not compare in the order of {}",
                type_def.display_name(),
                type_def.display_name()
            );
        }
        Ok(())
    }

    /// Whether the column's values are encoded before they are stored: an array column, or a
    /// column whose type is a custom type of a STRICT table.
    pub(crate) fn column_has_custom_type(&self, column: &Column, is_strict: bool) -> bool {
        // Typed columns are not custom types. The typer converts their values.
        column.is_array()
            || (column.value_type().is_none()
                && self.get_type_def(&column.ty_str, is_strict).is_some())
    }

    /// Whether the column has an array, STRUCT, or UNION type.
    fn column_has_composite_type(&self, column: &Column, is_strict: bool) -> bool {
        if column.value_type().is_some() {
            // The typer reads and writes the values of a typed column.
            return false;
        }
        column.is_array()
            || self
                .resolve_type(&column.ty_str, is_strict)
                .ok()
                .flatten()
                .is_some_and(|resolved| {
                    resolved
                        .chain
                        .iter()
                        .any(|type_def| type_def.is_struct() || type_def.is_union())
                })
    }

    /// Fails when `column` is lossy, so it cannot be an index, UNIQUE, PRIMARY KEY
    /// or FOREIGN KEY column. See [Self::column_is_lossy].
    pub(crate) fn check_column_can_be_key(
        &self,
        column: &Column,
        is_strict: bool,
    ) -> crate::Result<()> {
        if column.value_type().is_some() {
            // The typer decides whether its type can be a key.
            return Ok(());
        }
        if column.is_array()
            && self
                .get_type_def(&column.ty_str, is_strict)
                .is_some_and(|type_def| self.type_is_enum(type_def))
        {
            crate::bail_parse_error!(
                "column '{}' of type '{}[]' cannot be a key: the elements of an array of an enum type compare as their ids, not in the order of the enum",
                column.name.as_str(),
                type_key::display_name_of_key(&column.ty_str)
            );
        }
        if !self.column_is_lossy(column, is_strict) {
            return Ok(());
        }
        let brackets = "[]".repeat(column.array_dimensions() as usize);
        let name = column.name.as_str();
        // A type that cannot be resolved counts as lossy and has no primitive,
        // so the hint falls back to the type's name.
        let primitive = match self.resolve_type_unchecked(&column.ty_str) {
            Ok(Some(resolved)) => resolved.primitive,
            _ => type_key::display_name_of_key(&column.ty_str),
        };
        crate::bail_parse_error!(
            "column '{name}' of type '{}{brackets}' cannot be a key: its type cannot be resolved. Index CAST({name} AS {primitive}{brackets}) instead",
            type_key::display_name_of_key(&column.ty_str)
        );
    }

    /// Whether different stored values of the column might read back as the same
    /// value, so a key on the column would tell apart values that queries
    /// treat as equal. A type that cannot be resolved is lossy.
    pub(crate) fn column_is_lossy(&self, column: &Column, is_strict: bool) -> bool {
        // A typed column stores each value as the typer reads it.
        column.value_type().is_none() && self.resolve_type(&column.ty_str, is_strict).is_err()
    }

    pub fn type_by_key(&self, key: &type_key::TypeKey) -> Option<&Arc<TypeDef>> {
        self.type_registry.get(&key.registry_key())
    }

    /// Look up a custom type definition by name without a strictness check.
    /// Only use this for operations that aren't column-scoped (e.g. DROP TYPE,
    /// CREATE TABLE validation, CAST).
    pub fn get_type_def_unchecked(&self, type_name: &str) -> Option<&Arc<TypeDef>> {
        // Types come only from a dialect with built-in types and from CREATE
        // TYPE, so the registry of a SQLite schema is usually empty. Each
        // INSERT looks up the type of each column, and the key allocates two
        // times.
        if self.type_registry.is_empty() {
            return None;
        }
        self.type_registry.get(&type_registry_key(type_name))
    }

    /// The OUTPUT of the type named `type_name`, or of the type a domain is
    /// based on.
    pub fn type_output(
        &self,
        type_name: &str,
        is_strict: bool,
    ) -> Option<crate::types::TextOutput> {
        self.resolve_type(type_name, is_strict)
            .ok()
            .flatten()?
            .base_type()?
            .output
            .clone()
    }

    /// The type that a comparison and the other conditions give a value of,
    /// when the schema has one (see `Type::is_type_of_conditions`).
    pub(crate) fn type_of_conditions(&self) -> Option<&Arc<TypeDef>> {
        self.type_registry
            .values()
            .find(|type_def| type_def.is_type_of_conditions)
    }

    /// Resolve a custom type fully: look it up (with strictness gate) and chase
    /// the base-type chain to the ultimate primitive.
    /// Returns `Ok(None)` if the type is not registered (or the table isn't strict).
    pub(crate) fn resolve_type(
        &self,
        type_name: &str,
        is_strict: bool,
    ) -> crate::Result<Option<ResolvedType>> {
        if !is_strict {
            return Ok(None);
        }
        self.resolve_type_unchecked(type_name)
    }

    /// Resolve a custom type fully without a strictness check.
    /// Returns `Ok(None)` if the type is not in the registry.
    pub(crate) fn resolve_type_unchecked(
        &self,
        type_name: &str,
    ) -> crate::Result<Option<ResolvedType>> {
        // As in `get_type_def_unchecked`: an empty registry has no type for
        // any key, and the key allocates two times.
        if self.type_registry.is_empty() {
            return Ok(None);
        }
        let key = type_registry_key(type_name);
        if !self.type_registry.contains_key(&key) {
            return Ok(None);
        }
        let (primitive, chain) = self.resolve_base_type_chain(type_name)?;
        Ok(Some(ResolvedType { primitive, chain }))
    }

    /// The plain SQL type the type takes as input: its input type, followed
    /// through custom types. A type declared `(value date)` takes text, as
    /// date is declared `(value text)`. Fails for a name a STRICT column
    /// can't be declared with, such as `(value float)`.
    pub(crate) fn plain_input_type(&self, resolved: &ResolvedType) -> Result<StrictType> {
        self.plain_value_type(&resolved.leaf().name, resolved.input_type())
    }

    /// FIXME(pg-catalog): This proxies a missing pg_cast entry by checking for an ENCODE and a text input. A lookup in a pg_cast table replaces this.
    /// Whether `resolved` is a type that reads text and has an ENCODE, such as
    /// date or json, in a dialect that refuses a CAST from such a type to a
    /// type that does not read text (see
    /// `Dialect::text_input_types_refuse_other_kinds`). A number stored into
    /// or cast to such a type is not refused; it is read as its text. The
    /// check looks at what the type declares, not at its name.
    pub(crate) fn refuses_non_text_input(
        &self,
        resolved: &ResolvedType,
        dialect: &dyn crate::dialect::Dialect,
    ) -> Result<bool> {
        if !dialect.text_input_types_refuse_other_kinds() {
            return Ok(false);
        }
        let has_encode = resolved
            .chain
            .iter()
            .any(|type_def| type_def.encode().is_some());
        Ok(has_encode
            && matches!(
                self.plain_input_type(resolved)?,
                StrictType::Stores(crate::types::StorageClass::Text)
            ))
    }

    /// Whether a CAST from `resolved` to a number or boolean type is allowed
    /// although the type reads text (see `TypeDef::casts_to_numbers_and_booleans`).
    pub(crate) fn casts_to_numbers_and_booleans(&self, resolved: &ResolvedType) -> bool {
        resolved
            .chain
            .iter()
            .any(|type_def| type_def.casts_to_numbers_and_booleans)
    }

    /// The plain SQL type that `value_type`, the value type of type
    /// `type_name`, leads to through custom types. `type_name` need not be in
    /// the schema yet, so CREATE TYPE can check its own value type.
    fn plain_value_type(&self, type_name: &str, value_type: &str) -> Result<StrictType> {
        let mut input_type = value_type.to_string();
        let mut seen = vec![type_name.to_lowercase()];
        loop {
            if self.names_its_own_storage_class(&input_type) {
                break;
            }
            if seen.contains(&input_type.to_lowercase()) {
                return Err(LimboError::ParseError(format!(
                    "the value types of type {type_name} lead back to type {input_type}"
                )));
            }
            match self.resolve_type_unchecked(&input_type)? {
                Some(next) => {
                    seen.push(input_type.to_lowercase());
                    input_type = next.input_type().to_string();
                }
                None => break,
            }
        }
        StrictType::named(&input_type).ok_or_else(|| {
            LimboError::ParseError(format!(
                "type {type_name} takes values of type {input_type}, which is not INTEGER, REAL, TEXT, BLOB, ANY or a custom type"
            ))
        })
    }

    /// Whether `type_name` is a built-in type that takes the plain type of
    /// its own name, as the registered `text` takes TEXT.
    fn names_its_own_storage_class(&self, type_name: &str) -> bool {
        self.get_type_def_unchecked(type_name)
            .is_some_and(|type_def| type_def.is_storage_class_type())
    }

    /// `type_def` itself, or the type a domain is based on: a domain stores,
    /// sorts and computes with its values as that type does. None for a domain
    /// over a plain SQLite type, such as `CREATE DOMAIN pos AS integer`.
    pub(crate) fn without_domains(&self, type_def: &Arc<TypeDef>) -> Result<Option<Arc<TypeDef>>> {
        if !type_def.is_domain {
            return Ok(Some(type_def.clone()));
        }
        let resolved = self
            .resolve_type_unchecked(&type_def.name)?
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "domain {} is not registered",
                    type_def.display_name()
                ))
            })?;
        Ok(resolved.base_type().cloned())
    }

    /// Returns whether a domain in the column's type chain has NOT NULL, and the
    /// domain CHECK constraints with `value` rewritten to the column name. An
    /// array column has none: its elements are checked one by one as they are
    /// stored.
    pub(crate) fn column_domain_constraints(
        &self,
        column: &Column,
    ) -> Result<(bool, Vec<CheckConstraint>)> {
        let mut checks = vec![];
        // The typer checks the constraints of a typed domain.
        if column.is_array() || column.value_type().is_some() {
            return Ok((false, checks));
        }
        let Ok(Some(resolved)) = self.resolve_type_unchecked(&column.ty_str) else {
            return Ok((false, checks));
        };
        if !resolved.is_domain() {
            return Ok((false, checks));
        }
        let col_name = column.name.clone();
        for td in &resolved.chain {
            for (i, dc) in td.domain_checks.iter().enumerate() {
                let rewritten = rewrite_value_to_column(&dc.check, &col_name);
                checks.try_push(CheckConstraint {
                    name: Some(td.domain_check_name(i)),
                    expr: *rewritten,
                    source: None,
                    column: Some(col_name.clone()),
                    domain: Some(td.stored_name().to_string()),
                    bound: None,
                })?;
            }
        }
        Ok((resolved.not_null(), checks))
    }

    pub fn type_registry(&self) -> &type_registry::TypeRegistry {
        &self.type_registry
    }

    /// Adds a type that a user made.
    pub(crate) fn add_user_type(&mut self, key: String, type_def: Arc<TypeDef>) {
        self.type_registry.insert_user(key, type_def);
    }

    pub(crate) fn remove_type(&mut self, type_name: &str) {
        self.type_registry.remove(&type_registry_key(type_name));
    }

    /// The types that users made in `namespace`, each before the types that its
    /// definition names.
    pub fn user_types_in_drop_order(&self, namespace: NamespaceId) -> Result<Vec<Arc<TypeDef>>> {
        let mut remaining: Vec<Arc<TypeDef>> = self
            .type_registry
            .types_of(namespace)
            .cloned()
            .try_collect()?;
        remaining.sort_by_key(|type_def| type_def.registry_key());
        let mut ordered = <Vec<_> as TursoVecExt<_>>::with_capacity(remaining.len());
        while !remaining.is_empty() {
            let mut free = None;
            for (index, candidate) in remaining.iter().enumerate() {
                let mut is_named = false;
                for other in &remaining {
                    if !Arc::ptr_eq(other, candidate)
                        && crate::translate::schema::type_def_uses_type(
                            other,
                            &candidate.registry_key(),
                        )?
                    {
                        is_named = true;
                        break;
                    }
                }
                if !is_named {
                    free = Some(index);
                    break;
                }
            }
            let index = free.expect("the definitions of types do not name each other in a cycle");
            ordered.try_push(remaining.remove(index))?;
        }
        Ok(ordered)
    }

    /// Describes the first column, stored expression or type outside
    /// `namespace` that uses `type_def`.
    pub fn first_use_of_type_outside(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        type_def: &TypeDef,
        namespace: NamespaceId,
    ) -> Result<Option<String>> {
        crate::translate::schema::first_use_of_type_outside(self, dialect, type_def, namespace)
    }

    /// Chase the base type chain: domain_a → domain_b → integer
    /// Returns (ultimate_primitive, ordered_chain_of_TypeDefs)
    /// The chain is ordered from child to ancestor.
    /// Errors on cycles or missing intermediate types.
    pub(crate) fn resolve_base_type_chain(
        &self,
        type_name: &str,
    ) -> crate::Result<(String, Vec<Arc<TypeDef>>)> {
        let mut chain = vec![];
        let mut visited = std::collections::HashSet::new();
        let mut current = type_registry_key(type_name);

        loop {
            if !visited.insert(current.clone()) {
                return Err(crate::LimboError::ParseError(format!(
                    "circular type dependency detected: {current}"
                )));
            }
            match self.type_registry.get(&current) {
                Some(td) => {
                    chain.try_push(Arc::clone(td))?;
                    let base = type_registry_key(td.base());
                    if td.is_storage_class_type() {
                        return Ok((current, chain));
                    }
                    current = base;
                }
                None => {
                    // current is not in the registry — it's a primitive
                    return Ok((current, chain));
                }
            }
        }
    }

    /// Parse a CREATE TYPE SQL string and add the type to the in-memory
    /// registry.
    pub(crate) fn add_type_from_sql(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        sql: &str,
    ) -> crate::Result<()> {
        self.insert_type_from_sql(dialect, sql, crate::type_ordering::RankSource::Added)?;
        self.update_value_types()
    }

    /// Parse a CREATE TYPE or CREATE DOMAIN SQL string and add the type to the
    /// in-memory registry without working out the kinds of value it reads as and
    /// stores.
    fn insert_type_from_sql(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        sql: &str,
        rank_source: crate::type_ordering::RankSource,
    ) -> crate::Result<()> {
        use crate::ast::{Cmd, Stmt};

        let cmd = crate::dialect::parse_statement(dialect, sql);
        match cmd {
            Ok(Some(Cmd::Stmt(Stmt::CreateType {
                type_name, body, ..
            }))) => {
                let type_def = TypeDef::from_create_type(
                    &self.enum_ranks,
                    rank_source,
                    &type_name,
                    &body,
                    sql.to_string(),
                )?;
                self.type_registry
                    .insert_user(type_registry_key(&type_name), Arc::new(type_def));
            }
            Ok(Some(Cmd::Stmt(Stmt::CreateDomain {
                domain_name,
                base_type,
                default,
                not_null,
                constraints,
                ..
            }))) => {
                let type_def = TypeDef::from_domain(
                    &domain_name,
                    &base_type,
                    not_null,
                    &constraints,
                    default,
                    sql.to_string(),
                );
                self.type_registry
                    .insert_user(type_registry_key(&domain_name), Arc::new(type_def));
            }
            _ => {
                return Err(crate::LimboError::ParseError(format!(
                    "invalid type sql: {sql}"
                )));
            }
        }
        Ok(())
    }

    /// Works out the kinds of value each newly added type reads as and
    /// stores. A type's kinds can depend on the kinds of the types its
    /// definition names (see type_def_uses_type), so a type is worked out only
    /// after all of those are, whatever order the types were added in. Built-in
    /// types name their kinds when they are created.
    fn update_value_types(&mut self) -> Result<()> {
        let mut pending: std::vec::Vec<String> = self
            .type_registry
            .iter()
            .filter(|(_, type_def)| type_def.kinds_pending())
            .map(|(key, _)| key.clone())
            .collect();
        pending.sort();
        // For each pending type, the other pending types its definition names.
        let mut waits_for: std::vec::Vec<(String, std::vec::Vec<String>)> = std::vec::Vec::new();
        for key in &pending {
            let type_def = &self.type_registry[key];
            let mut names = std::vec::Vec::new();
            for other in &pending {
                if type_def_uses_type(type_def, other)? {
                    names.push(other.clone());
                }
            }
            waits_for.push((key.clone(), names));
        }
        while !waits_for.is_empty() {
            let (ready, waiting): (std::vec::Vec<_>, std::vec::Vec<_>) =
                waits_for.into_iter().partition(|(_, names)| {
                    names
                        .iter()
                        .all(|name| !self.type_registry[name].kinds_pending())
                });
            if ready.is_empty() {
                let names: std::vec::Vec<&str> = waiting
                    .iter()
                    .map(|(key, _)| self.type_registry[key].name.as_str())
                    .collect();
                return Err(LimboError::ParseError(match names.as_slice() {
                    [name] => format!("cannot tell the kinds of type {name}: it names itself"),
                    _ => format!(
                        "cannot tell the kinds of types {}: they name each other",
                        names.join(", ")
                    ),
                }));
            }
            for (key, _) in ready {
                let type_def = &self.type_registry[&key];
                let Some(stored) = stored_value_type(type_def, self) else {
                    return Err(LimboError::ParseError(format!(
                        "cannot tell what kind of value type {} stores",
                        type_def.display_name()
                    )));
                };
                let mut updated = (**type_def).clone();
                updated.set_kinds(stored);
                self.type_registry.replace(key, Arc::new(updated));
            }
            waits_for = waiting;
        }
        Ok(())
    }

    /// Load type definitions from CREATE TYPE SQL strings and resolve custom
    /// type affinities on all STRICT tables.
    fn load_type_definitions(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        type_sqls: &[String],
    ) -> crate::Result<()> {
        for sql in type_sqls {
            self.insert_type_from_sql(dialect, sql, crate::type_ordering::RankSource::Loaded)
                .map_err(|e| {
                    crate::LimboError::Corrupt(format!("malformed database schema - {e}"))
                })?;
        }
        self.update_value_types()
            .map_err(|e| crate::LimboError::Corrupt(format!("malformed database schema - {e}")))?;
        self.resolve_all_custom_type_affinities()?;
        Ok(())
    }

    /// Resolve custom type affinities for all STRICT tables in the schema.
    /// Call this after loading user-defined types from __turso_internal_types
    /// so that columns declared with custom types use the BASE type's affinity.
    fn resolve_all_custom_type_affinities(&mut self) -> Result<()> {
        let mut tables: SmallVec<[_; 8]> = SmallVec::with_capacity(8);
        for (namespace, name, table) in self
            .namespaces
            .iter()
            .flat_map(|(namespace, objects)| {
                objects
                    .tables
                    .iter()
                    .map(move |(name, table)| (*namespace, name, table))
            })
            .filter(|(_, _, t)| {
                t.is_strict()
                    && t.btree().is_some_and(|bt| {
                        bt.columns
                            .iter()
                            .any(|c| self.get_type_def_unchecked(&c.ty_str).is_some())
                    })
            })
        {
            let bt = table.btree().expect("checked btree table");
            let mut modified = (*bt).clone();
            modified.resolve_types_and_domains(self)?;
            tables.push((
                namespace,
                name.clone(),
                Arc::new(Table::BTree(Arc::new(modified))),
            ));
        }
        for (namespace, name, table) in tables {
            self.namespace_mut(namespace).tables.insert(name, table);
        }
        Ok(())
    }

    pub(crate) fn is_unique_idx_name(&self, namespace: NamespaceId, name: &str) -> bool {
        self.get_index_by_name(namespace, name).is_none()
    }

    fn add_materialized_view(
        &mut self,
        namespace: NamespaceId,
        view: IncrementalView,
        table: Arc<Table>,
    ) {
        let name = normalize_ident(self.ident_rules, view.name());

        // Add to tables (so it appears as a regular table)
        #[cfg(feature = "conn_raw_api")]
        self.register_table_root_page(&name, table.as_ref());
        let objects = self.namespace_mut(namespace);
        objects.tables.insert(name.as_str().into(), table);

        // Store the definition used to compile maintenance programs.
        objects
            .view_maps_mut()
            .incremental_views
            .insert(name, Arc::new(Mutex::new(view)));
    }

    pub fn get_materialized_view(
        &self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<Arc<Mutex<IncrementalView>>> {
        let objects = self.namespace(namespace);
        let name = self.ident_rules.key(name);
        objects.view_maps().incremental_views.get(&*name).cloned()
    }

    /// Whether the view has its current storage marker and no hidden operator
    /// storage from an incompatible version.
    pub(crate) fn has_compatible_materialized_view_storage(
        &self,
        namespace: NamespaceId,
        view_name: &str,
    ) -> bool {
        let objects = self.namespace(namespace);
        let view_name = normalize_ident(self.ident_rules, view_name);
        objects
            .tables
            .contains_key(dbsp_version_marker_table_name(&view_name).as_str())
            && !self.dbsp_storage_version_mismatch(namespace, &view_name)
    }

    /// True when a metadata marker or operator table for this view exists
    /// under a different storage version than the current one.
    fn dbsp_storage_version_mismatch(&self, namespace: NamespaceId, view_name: &str) -> bool {
        let objects = self.namespace(namespace);
        let view_name = normalize_ident(self.ident_rules, view_name);
        objects.tables.keys().any(|table_name| {
            if let Some((version_str, stored_view_name)) = table_name
                .strip_prefix(DBSP_METADATA_TABLE_PREFIX)
                .and_then(|suffix| suffix.split_once('_'))
            {
                return stored_view_name == view_name
                    && version_str
                        .parse::<u32>()
                        .is_ok_and(|version| version != DBSP_CIRCUIT_VERSION);
            }
            table_name
                .strip_prefix(DBSP_TABLE_PREFIX)
                .or_else(|| table_name.strip_prefix(DBSP_MULTISET_TABLE_PREFIX))
                .or_else(|| table_name.strip_prefix(DBSP_ARRANGEMENT_TABLE_PREFIX))
                .and_then(|suffix| suffix.split_once('_'))
                .is_some_and(|(version_str, name)| {
                    // A legacy base/branch state table or a node-owned table
                    // (`<view>__n<node_id>`).
                    crate::incremental::view::state_key_belongs_to_view(name, &view_name)
                        && version_str
                            .parse::<u32>()
                            .is_ok_and(|v| v != DBSP_CIRCUIT_VERSION)
                })
        })
    }

    pub fn is_materialized_view(&self, namespace: NamespaceId, name: &str) -> bool {
        let objects = self.namespace(namespace);
        let name = self.ident_rules.key(name);
        objects.view_maps().incremental_views.contains_key(&*name)
    }

    pub(crate) fn incompatible_materialized_view_root(
        &self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<i64> {
        let objects = self.namespace(namespace);
        objects
            .view_maps()
            .incompatible_materialized_view_roots
            .get(&normalize_ident(self.ident_rules, name))
            .copied()
    }

    pub(crate) fn materialized_view_exists(&self, namespace: NamespaceId, name: &str) -> bool {
        self.is_materialized_view(namespace, name)
            || self
                .incompatible_materialized_view_root(namespace, name)
                .is_some()
    }

    /// Apply a function to a table's incompatible dependent materialized views
    pub(crate) fn with_incompatible_dependent_views<F, T>(
        &self,
        namespace: NamespaceId,
        table_name: &str,
        f: F,
    ) -> T
    where
        F: FnOnce(&[&String]) -> T,
    {
        let objects = self.namespace(namespace);
        let table_name = self.ident_rules.key(table_name);
        let mut views: SmallVec<[&String; 8]> = SmallVec::with_capacity(8);

        // Get all materialized views that depend on this table
        if let Some(v) = objects
            .view_maps()
            .table_to_materialized_views
            .get(&*table_name)
        {
            v.iter()
                .filter(|key| {
                    let (view_namespace, view_name) = self.demangle_name(key);
                    self.namespace(view_namespace)
                        .view_maps()
                        .incompatible_views
                        .contains(view_name)
                })
                .for_each(|n| views.push(n));
        }
        f(&views)
    }

    pub(crate) fn remove_view(&mut self, namespace: NamespaceId, name: &str) -> Result<()> {
        let name = normalize_ident(self.ident_rules, name);
        let objects = self.namespace_mut(namespace);

        if objects.views.contains_key(&name) {
            objects.views.remove(&name);
            objects.view_order.retain(|view| view != &name);
            Ok(())
        } else if objects.view_maps().incremental_views.contains_key(&name)
            || objects
                .view_maps()
                .incompatible_materialized_view_roots
                .contains_key(&name)
        {
            // Remove every version marker and hidden operator table of this
            // view, including incompatible older storage versions. They are
            // tables of the root namespace named after the view's key.
            let view_key = mangle_name(namespace, &name);
            let hidden_tables: Vec<String> = self
                .namespace(NamespaceId::ROOT)
                .tables
                .keys()
                .filter(|table_name| {
                    crate::incremental::view::state_table_belongs_to_view(table_name, &view_key)
                })
                .map(|table_name| table_name.to_string())
                .try_collect()?;
            // Remove from tables
            self.remove_table(namespace, &name);
            for table in hidden_tables {
                self.remove_table(NamespaceId::ROOT, &table);
                self.remove_indices_for_table(NamespaceId::ROOT, &table);
            }

            // Remove from materialized view tracking
            if let Some(maps) = self.namespace_mut(namespace).view_maps.as_deref_mut() {
                maps.incremental_views.remove(&name);
                maps.incompatible_views.remove(&name);
                maps.incompatible_materialized_view_roots.remove(&name);

                // Remove from table_to_materialized_views dependencies, which
                // live with the tables the view reads, in any namespace
                maps.table_to_materialized_views.remove(&name);
            }
            for objects in self.namespaces.values_mut() {
                let Some(maps) = objects.view_maps.as_deref_mut() else {
                    continue;
                };
                for views in maps.table_to_materialized_views.values_mut() {
                    views.retain(|v| v != &view_key);
                }
            }

            Ok(())
        } else {
            Err(crate::LimboError::UndefinedTable(format!(
                "no such view: {name}"
            )))
        }
    }

    /// Register that a materialized view depends on a table
    /// Records that the materialized view known by `view_key` reads
    /// `table_name` of `namespace`. A view key is the view's mangled name:
    /// its bare name in the root namespace, `__turso_ns<id>_<name>` in a
    /// namespace. The maintenance machinery, the change log and the
    /// view's hidden state tables all know a view by its key.
    pub fn add_materialized_view_dependency(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
        view_key: &str,
    ) {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        let table_name = normalize_ident(rules, table_name);
        let view_name = view_key.to_string();

        let views = objects
            .view_maps_mut()
            .table_to_materialized_views
            .entry(table_name)
            .or_insert_with(|| vec![]);
        if !views.contains(&view_name) {
            views.push(view_name);
            views.sort();
        }
    }

    /// Get all materialized views that depend on a given table
    /// The keys of the materialized views that read `table_name` of
    /// `namespace`.
    pub(crate) fn get_dependent_materialized_views(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Vec<String> {
        let objects = self.namespace(namespace);
        if objects.view_maps().table_to_materialized_views.is_empty() {
            return vec![];
        }
        let table_name = normalize_ident(self.ident_rules, table_name);
        objects
            .view_maps()
            .table_to_materialized_views
            .get(&table_name)
            .cloned()
            .unwrap_or_else(|| vec![])
    }

    /// Return every materialized view transitively affected by the initially
    /// touched views, with dependencies before their consumers.
    ///
    /// The transaction change log creates downstream subscriptions while an
    /// upstream maintenance program writes its view btree. Computing the
    /// reachable schedule up front ensures those newly captured deltas are
    /// consumed later in the same commit instead of being omitted from a
    /// snapshot of the initially touched state map.
    /// The keys of the materialized views to maintain after the views in
    /// `initially_touched` changed, in dependency order: a view before the
    /// views that read it.
    pub(crate) fn materialized_view_maintenance_order(
        &self,
        initially_touched: Vec<String>,
    ) -> Result<Vec<String>> {
        let dependents_of = |view_key: &str| -> Vec<String> {
            let (namespace, view_name) = self.demangle_name(view_key);
            self.namespace(namespace)
                .view_maps()
                .table_to_materialized_views
                .get(view_name)
                .cloned()
                .unwrap_or_else(|| vec![])
        };
        let mut reachable = HashSet::default();
        let mut pending = initially_touched;
        while let Some(view_key) = pending.pop() {
            let (namespace, view_name) = self.demangle_name(&view_key);
            if !self.is_materialized_view(namespace, view_name)
                || !reachable.insert(view_key.clone())
            {
                continue;
            }
            pending.try_extend(dependents_of(&view_key))?;
        }

        dependency_order(&reachable, dependents_of)?.ok_or_else(|| {
            LimboError::InternalError("circular materialized-view dependency".to_string())
        })
    }

    /// Add a regular (non-materialized) view
    fn add_view(&mut self, namespace: NamespaceId, view: View) -> Result<()> {
        self.check_object_name_conflict(namespace, &view.name, SchemaObjectType::View)?;
        let name = normalize_ident(self.ident_rules, &view.name);
        let objects = self.namespace_mut(namespace);
        objects.view_order.try_push_back(name.clone())?;
        objects.views.insert(name, Arc::new(view));
        Ok(())
    }

    /// Get a regular view by name
    pub fn get_view(&self, namespace: NamespaceId, name: &str) -> Option<Arc<View>> {
        let objects = self.namespace(namespace);
        let name = normalize_ident(self.ident_rules, name);
        objects.views.get(&name).cloned()
    }

    fn add_trigger(
        &mut self,
        namespace: NamespaceId,
        trigger: Trigger,
        table_name: &str,
    ) -> Result<()> {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        // Triggers have their own namespace and duplicate trigger names
        // are checked in `translate_create_trigger`
        let table_name = normalize_ident(rules, table_name);

        // See [Schema::add_index] for why we push to the front of the deque.
        objects
            .triggers
            .entry(table_name)
            .or_default()
            .push_front(Arc::new(trigger));

        Ok(())
    }

    pub(crate) fn remove_trigger(&mut self, namespace: NamespaceId, name: &str) -> Result<()> {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        let name = normalize_ident(rules, name);

        let mut removed = false;
        for triggers_list in objects.triggers.values_mut() {
            for i in 0..triggers_list.len() {
                let trigger = &triggers_list[i];
                if ident::same(rules, &trigger.name, &name) {
                    removed = true;
                    triggers_list.remove(i);
                    break;
                }
            }
            if removed {
                break;
            }
        }
        if !removed {
            return Err(crate::LimboError::ParseError(format!(
                "no such trigger: {name}"
            )));
        }
        Ok(())
    }
    pub(crate) fn remove_triggers_for_table(&mut self, namespace: NamespaceId, table_name: &str) {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        let table_name = normalize_ident(rules, table_name);
        objects.triggers.remove(&table_name);
    }

    pub(crate) fn set_trigger_target_database_id(
        &mut self,
        namespace: NamespaceId,
        trigger_name: &str,
        target_database_id: usize,
    ) -> Result<()> {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        let trigger_name = normalize_ident(rules, trigger_name);
        let trigger = objects
            .triggers
            .values_mut()
            .flatten()
            .find(|trigger| ident::same(rules, &trigger.name, &trigger_name))
            .ok_or_else(|| {
                crate::LimboError::InternalError(format!(
                    "new trigger {trigger_name} was not loaded into the schema"
                ))
            })?;
        Arc::make_mut(trigger).target_database_id = Some(target_database_id);
        Ok(())
    }

    /// Like [`Self::remove_triggers_for_table`] but only removes triggers whose
    /// `target_database_id` matches `target_db` (or is `None`, meaning
    /// "targets the parent schema's table of this name", which also
    /// applies). Used from `DROP TABLE main.t` to clean up temp triggers
    /// without accidentally removing ones that target `temp.t` or
    /// `aux.t` (the plain `remove_triggers_for_table` keys only on
    /// table name).
    pub(crate) fn remove_triggers_for_table_with_db(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
        target_db: usize,
    ) {
        let rules = self.ident_rules;
        let objects = self.namespace_mut(namespace);
        let table_name = normalize_ident(rules, table_name);
        let Some(bucket) = objects.triggers.get_mut(&table_name) else {
            return;
        };
        // Check once whether this schema has a table with the same name.
        // If it does, unqualified triggers resolve to that local table,
        // not to the one being dropped in `target_db`.
        let has_shadow_table = objects.tables.contains_key(table_name.as_str());
        bucket.retain(|trigger| {
            match trigger.target_database_id {
                Some(db) => db != target_db,
                // Unqualified triggers resolve to the local schema's table
                // first. Only remove when no local table shadows the name.
                None => has_shadow_table,
            }
        });
        if bucket.is_empty() {
            objects.triggers.remove(&table_name);
        }
    }

    /// The triggers of `sqlite_schema` on table `table_name` of `namespace`.
    pub fn get_triggers_for_table(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> impl Iterator<Item = &Arc<Trigger>> + Clone {
        let table_name = self.ident_rules.key(table_name);
        self.namespace(namespace)
            .triggers
            .get(&*table_name)
            .map(|triggers| triggers.iter())
            .unwrap_or_default()
    }

    pub(crate) fn get_trigger(&self, namespace: NamespaceId, name: &str) -> Option<Arc<Trigger>> {
        let objects = self.namespace(namespace);
        let name = normalize_ident(self.ident_rules, name);
        objects
            .triggers
            .values()
            .flatten()
            .find(|t| t.name == name)
            .cloned()
    }

    pub(crate) fn copy_table_valued_functions(&mut self, source: &Schema) {
        let source = source.namespace(NamespaceId::ROOT);
        let objects = self.namespace_mut(NamespaceId::ROOT);
        for (name, table) in &source.tables {
            if matches!(table.as_ref(), Table::Virtual(vtab)
                if vtab.kind == turso_ext::VTabKind::TableValuedFunction)
            {
                objects
                    .tables
                    .entry(name.clone())
                    .or_insert_with(|| table.clone());
            }
        }
    }

    pub fn add_btree_table(
        &mut self,
        namespace: NamespaceId,
        table: Arc<BTreeTable>,
    ) -> Result<()> {
        self.check_object_name_conflict(namespace, &table.name.key(), SchemaObjectType::Table)?;
        let name = table.name.key();
        #[cfg(feature = "conn_raw_api")]
        self.table_names_by_root_page
            .insert(table.root_page, name.clone());
        self.namespace_mut(namespace)
            .tables
            .insert(name.into(), Table::BTree(table).into());
        Ok(())
    }

    pub(crate) fn add_virtual_table(
        &mut self,
        namespace: NamespaceId,
        table: Arc<VirtualTable>,
    ) -> Result<()> {
        self.check_object_name_conflict(namespace, &table.name, SchemaObjectType::Table)?;
        let name = normalize_ident(self.ident_rules, &table.name);
        self.namespace_mut(namespace)
            .tables
            .insert(name.into(), Table::Virtual(table).into());
        Ok(())
    }

    pub fn get_table(&self, namespace: NamespaceId, name: &str) -> Option<Arc<Table>> {
        let name = self.normalize_table_lookup_name(name);
        self.namespace(namespace).tables.get(&*name).cloned()
    }

    #[cfg(feature = "conn_raw_api")]
    pub fn table_name_for_root_page(&self, root_page: i64) -> Option<&str> {
        self.table_names_by_root_page
            .get(&root_page)
            .map(String::as_str)
    }

    pub fn remove_table(&mut self, namespace: NamespaceId, table_name: &str) {
        let name = normalize_ident(self.ident_rules, table_name);
        let objects = self.namespace_mut(namespace);
        #[cfg(feature = "conn_raw_api")]
        let removed = objects.tables.remove(name.as_str());
        #[cfg(not(feature = "conn_raw_api"))]
        objects.tables.remove(name.as_str());

        // If this was a materialized view, also clean up the metadata
        if let Some(maps) = objects.view_maps.as_deref_mut() {
            maps.incremental_views.remove(&name);
        }
        #[cfg(feature = "conn_raw_api")]
        if let Some(table) = removed {
            self.unregister_table_root_page(&table);
        }
        self.analyze_stats.remove_table(namespace, &name);
    }

    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn register_table_root_page(&mut self, name: &str, table: &Table) {
        if let Table::BTree(table) = table {
            self.table_names_by_root_page
                .insert(table.root_page, normalize_ident(self.ident_rules, name));
        }
    }

    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn unregister_table_root_page(&mut self, table: &Table) {
        if let Table::BTree(table) = table {
            self.table_names_by_root_page.remove(&table.root_page);
        }
    }

    pub fn get_btree_table(&self, namespace: NamespaceId, name: &str) -> Option<Arc<BTreeTable>> {
        let name = self.normalize_table_lookup_name(name);
        if let Some(table) = self.namespace(namespace).tables.get(&*name) {
            table.btree()
        } else {
            None
        }
    }

    pub fn add_index(&mut self, namespace: NamespaceId, index: Arc<Index>) -> Result<()> {
        self.check_object_name_conflict(namespace, index.name.as_str(), SchemaObjectType::Index)?;
        let table_name = normalize_ident(self.ident_rules, &index.table_name);
        self.namespace_mut(namespace)
            .indexes
            .insert(table_name, index);
        Ok(())
    }

    pub fn get_indices(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> impl Iterator<Item = &Arc<Index>> {
        let name = self.ident_rules.key(table_name);
        self.namespace(namespace)
            .indexes
            .by_table()
            .get(&*name)
            .map(|v| v.iter())
            .unwrap_or_default()
            .filter(|i| !i.is_backing_btree_index())
    }

    pub(crate) fn get_unowned_backing_btrees(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> impl Iterator<Item = &Arc<Index>> {
        let name = self.ident_rules.key(table_name);
        self.namespace(namespace)
            .indexes
            .by_table()
            .get(&*name)
            .map(|v| v.iter())
            .unwrap_or_default()
            .filter(move |i| {
                i.is_backing_btree_index() && !self.backing_btree_has_owner(namespace, i)
            })
    }

    fn backing_btree_has_owner(&self, namespace: NamespaceId, backing_btree: &Index) -> bool {
        let objects = self.namespace(namespace);
        objects
            .indexes
            .by_table()
            .values()
            .flatten()
            .filter_map(|index| index.index_method.as_ref())
            .filter(|method| !method.definition().backing_btree)
            .any(|method| {
                method.backing_schema().indexes.iter().any(|owned| {
                    ident::same(self.ident_rules, &owned.name, backing_btree.name.as_str())
                })
            })
    }

    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    pub(crate) fn has_fts_index(&self, namespace: NamespaceId, table_name: &str) -> bool {
        self.get_indices(namespace, table_name).any(|idx| {
            idx.index_method.as_ref().is_some_and(|m| {
                m.definition().method_name == crate::index_method::fts::FTS_INDEX_METHOD_NAME
            })
        })
    }

    pub fn get_index(
        &self,
        namespace: NamespaceId,
        table_name: &str,
        index_name: &str,
    ) -> Option<&Arc<Index>> {
        let name = self.ident_rules.key(table_name);
        self.namespace(namespace)
            .indexes
            .by_table()
            .get(&*name)?
            .iter()
            .find(|index| ident::same(self.ident_rules, &index.name, index_name))
    }

    /// The index of the namespace named `name`, in any case of ASCII
    /// letters.
    pub(crate) fn get_index_by_name(
        &self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<&Arc<Index>> {
        self.namespace(namespace)
            .indexes
            .by_name(self.ident_rules, name)
    }

    pub(crate) fn remove_indices_for_table(&mut self, namespace: NamespaceId, table_name: &str) {
        let name = normalize_ident(self.ident_rules, table_name);
        self.namespace_mut(namespace).indexes.take_table(&name);
        self.analyze_stats.remove_table(namespace, &name);
    }

    pub(crate) fn remove_index(&mut self, namespace: NamespaceId, idx: &Index) {
        let rules = self.ident_rules;
        let name = normalize_ident(rules, &idx.table_name);
        self.namespace_mut(namespace)
            .indexes
            .remove(rules, &name, idx.name.as_str());
        self.analyze_stats
            .remove_index(namespace, &name, idx.name.as_str());
    }

    /// Update [Schema] by scanning the first root page (sqlite_schema)
    /// Returns IOResultOr<()> to allow async operation with external IO loop
    /// With `load_custom_types`, the types stored in the types table are
    /// loaded too.
    pub(crate) fn make_from_btree(
        &mut self,
        state: &mut MakeFromBtreeState,
        pager: &Arc<Pager>,
        syms: &SymbolTable,
        dialect: &Arc<dyn crate::dialect::Dialect>,
        load_custom_types: bool,
    ) -> IOResultOr<()> {
        let result = self.make_from_btree_internal(state, pager, syms, dialect, load_custom_types);
        if result.is_err() {
            state.cleanup(pager);
        } else if let Ok(IOResult::Done(..)) = result {
            turso_assert!(
                !state.read_tx_active,
                "make_from_btree must properly cleanup internal state in case of success"
            );
        }
        result
    }

    fn make_from_btree_internal(
        &mut self,
        state: &mut MakeFromBtreeState,
        pager: &Arc<Pager>,
        syms: &SymbolTable,
        dialect: &Arc<dyn crate::dialect::Dialect>,
        load_custom_types: bool,
    ) -> IOResultOr<()> {
        loop {
            tracing::debug!("make_from_btree: state.phase={:?}", state.phase);
            match &state.phase {
                MakeFromBtreePhase::Init => {
                    state.cursor = Some(BTreeCursor::new_table(Arc::clone(pager), 1, 10));
                    pager.begin_read_tx()?;
                    state.read_tx_active = true;

                    state.unbuilt = Some(UnbuiltViewsAndIndexes::default());

                    state.phase = MakeFromBtreePhase::Rewinding;
                }

                MakeFromBtreePhase::Rewinding => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in Init phase");
                    return_if_io!(cursor.rewind());
                    state.phase = MakeFromBtreePhase::FetchingRecord;
                }

                MakeFromBtreePhase::FetchingRecord => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in Init phase");
                    let row = return_if_io!(cursor.record());

                    let Some(row) = row else {
                        // EOF on the sqlite_schema scan. Hand off to the
                        // async sequence-descriptor walk — pulled out of
                        // the prior synchronous `populate_sequences(pager)`
                        // call so the schema state machine can yield
                        // `IOResult::IO` on each cursor read instead of
                        // blocking the pager. The Rewind/Fetch phases
                        // below pop the back of `state.sequence_sources`,
                        // install the descriptor, drop the cursor, and
                        // repeat until empty.
                        state.sequence_sources = self.sequence_backing_tables();
                        state.cursor = None;
                        state.phase = MakeFromBtreePhase::PopulatingSequencesRewind;
                        continue;
                    };

                    // Process the row (no IO - CPU only)
                    // sqlite schema table has 5 columns: type, name, tbl_name, rootpage, sql
                    let ty_value = row.get_value(0)?;
                    let ValueRef::Text(ty) = ty_value else {
                        return Err(
                            LimboError::ConversionError("Expected text value".into()).into()
                        );
                    };
                    let ValueRef::Text(name) = row.get_value(1)? else {
                        return Err(
                            LimboError::ConversionError("Expected text value".into()).into()
                        );
                    };
                    let table_name_value = row.get_value(2)?;
                    let ValueRef::Text(table_name) = table_name_value else {
                        return Err(
                            LimboError::ConversionError("Expected text value".into()).into()
                        );
                    };
                    let root_page_value = row.get_value(3)?;
                    let ValueRef::Numeric(crate::numeric::Numeric::Integer(root_page)) =
                        root_page_value
                    else {
                        return Err(
                            LimboError::ConversionError("Expected integer value".into()).into()
                        );
                    };
                    let sql_value = row.get_value(4)?;
                    let sql_textref = match sql_value {
                        ValueRef::Text(sql) => Some(sql),
                        _ => None,
                    };
                    let sql = sql_textref.map(|s| s.as_str());

                    let unbuilt = state
                        .unbuilt
                        .as_mut()
                        .expect("unbuilt must be initialized in Init phase");
                    // `make_from_btree` is called during database open before
                    // any connection exists, so there is no attached catalog
                    // to consult. Any `CREATE TEMP TRIGGER ... ON aux.x` row
                    // maps to `Some(INVALID_DB_ID)` until a connection-scoped
                    // reparse runs with a real resolver.
                    self.handle_schema_row(
                        &ty,
                        &name,
                        &table_name,
                        root_page,
                        sql,
                        syms,
                        unbuilt,
                        &|_| None,
                        &**dialect,
                    )?;

                    state.phase = MakeFromBtreePhase::Advancing;
                }

                MakeFromBtreePhase::Advancing => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in Init phase");
                    return_if_io!(cursor.next());
                    state.phase = MakeFromBtreePhase::FetchingRecord;
                }

                MakeFromBtreePhase::PopulatingSequencesRewind => {
                    // Either no sources left → load the types, or pop the
                    // next source and rewind its cursor.
                    if state.sequence_sources.is_empty() {
                        state.cursor = None;
                        state.phase = MakeFromBtreePhase::LoadingTypesStart;
                        continue;
                    }
                    // Drop any cursor from a previous source before opening
                    // the new one (Drop logic on the BTreeCursor releases
                    // its page pins).
                    state.cursor = None;
                    let source = state
                        .sequence_sources
                        .last()
                        .expect("non-empty checked above");
                    // MVCC backing tables that haven't been checkpointed
                    // yet carry the negative-root sentinel; the pager
                    // can't read them directly. Skip — the SQL fallback
                    // (`Connection::populate_sequences_via_sql`) will
                    // load them via the MVCC row layer.
                    if source.root_page <= 0 {
                        state.sequence_sources.pop();
                        continue;
                    }
                    let cursor =
                        BTreeCursor::new_table(pager.clone(), source.root_page, source.num_columns);
                    state.cursor = Some(cursor);
                    let cursor = state.cursor.as_mut().expect("just set");
                    return_if_io!(cursor.rewind());
                    state.phase = MakeFromBtreePhase::PopulatingSequencesFetch;
                }

                MakeFromBtreePhase::PopulatingSequencesFetch => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in PopulatingSequencesRewind");
                    let record = return_if_io!(cursor.record());
                    let source = state.sequence_sources.pop().expect("at least one source");
                    let record = record.ok_or_else(|| {
                        LimboError::Corrupt(format!(
                            "internal sequence backing table for \"{}\" is empty; \
                             the descriptor metadata row must always be present",
                            source.sequence_name
                        ))
                    })?;
                    let metadata = Self::read_sequence_metadata(record).ok_or_else(|| {
                        LimboError::Corrupt(format!(
                            "internal sequence backing table for \"{}\" descriptor \
                             row is malformed (expected integers for \
                             start/inc/min/max/cycle)",
                            source.sequence_name
                        ))
                    })?;
                    self.install_sequence_descriptor(&source.sequence_name, metadata)?;
                    // Drop the cursor before transitioning back so we
                    // release its page pins before the next source's
                    // rewind starts.
                    state.cursor = None;
                    state.phase = MakeFromBtreePhase::PopulatingSequencesRewind;
                }

                MakeFromBtreePhase::LoadingTypesStart => {
                    let types_table = self
                        .get_btree_table(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
                        .filter(|_| load_custom_types);
                    match types_table {
                        // A types table created in MVCC mode and not yet
                        // checkpointed has a negative root page and its rows
                        // live only in the MVCC log, which the pager can't read.
                        Some(table) if table.root_page > 0 => {
                            state.cursor = Some(BTreeCursor::new_table(
                                Arc::clone(pager),
                                table.root_page,
                                table.columns().len(),
                            ));
                            state.phase = MakeFromBtreePhase::LoadingTypesRewind;
                        }
                        _ => state.phase = MakeFromBtreePhase::BuildingIndexes,
                    }
                }

                MakeFromBtreePhase::LoadingTypesRewind => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in LoadingTypesStart");
                    return_if_io!(cursor.rewind());
                    state.phase = MakeFromBtreePhase::LoadingTypesFetch;
                }

                MakeFromBtreePhase::LoadingTypesFetch => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in LoadingTypesStart");
                    let Some(record) = return_if_io!(cursor.record()) else {
                        state.cursor = None;
                        state.phase = MakeFromBtreePhase::BuildingIndexes;
                        continue;
                    };
                    state
                        .type_sqls
                        .push(Self::type_sql_from_record(&record.as_record_ref())?);
                    state.phase = MakeFromBtreePhase::LoadingTypesAdvance;
                }

                MakeFromBtreePhase::LoadingTypesAdvance => {
                    let cursor = state
                        .cursor
                        .as_mut()
                        .expect("cursor must be initialized in LoadingTypesStart");
                    return_if_io!(cursor.next());
                    state.phase = MakeFromBtreePhase::LoadingTypesFetch;
                }

                MakeFromBtreePhase::BuildingIndexes => {
                    pager.end_read_tx();
                    state.read_tx_active = false;

                    let unbuilt = state
                        .unbuilt
                        .take()
                        .expect("unbuilt must be initialized in Init phase");
                    let type_sqls = std::mem::replace(&mut state.type_sqls, vec![]);
                    self.populate_types_views_then_indices(
                        dialect, syms, &type_sqls, unbuilt, false,
                    )?;

                    state.phase = MakeFromBtreePhase::Done;
                    return Ok(IOResult::Done(()));
                }

                MakeFromBtreePhase::Done => {
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// The CREATE TYPE statement stored in a row of the types table,
    /// which is (name TEXT PRIMARY KEY, sql TEXT).
    pub(crate) fn type_sql_from_record(record: &ImmutableRecordRef) -> Result<String> {
        match record.get_value_opt(1) {
            Some(ValueRef::Text(sql)) => Ok(sql.as_str().to_string()),
            _ => Err(LimboError::Corrupt(format!(
                "{TURSO_TYPES_TABLE_NAME} contains a row without CREATE TYPE sql"
            ))),
        }
    }

    /// Populate indices parsed from the schema.
    /// from_sql_indexes: indices explicitly created with CREATE INDEX
    /// automatic_indices: indices created automatically for primary key and unique constraints
    pub fn populate_indices(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        syms: &SymbolTable,
        from_sql_indexes: Vec<UnparsedFromSqlIndex>,
        automatic_indices: HashMap<String, Vec<(String, i64)>>,
        mvcc_enabled: bool,
    ) -> Result<()> {
        for automatic_index in automatic_indices {
            // Autoindexes must be parsed in definition order.
            // The SQL statement parser enforces that the column definitions come first, and compounds are defined after that,
            // e.g. CREATE TABLE t (a, b, UNIQUE(a, b)), and you can't do something like CREATE TABLE t (a, b, UNIQUE(a, b), c);
            // Hence, we can process the singles first (unique_set.columns.len() == 1), and then the compounds (unique_set.columns.len() > 1).
            let (namespace, table_name) = self.demangle_name(&automatic_index.0);
            let table = self.get_btree_table(namespace, table_name).ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "sqlite_schema contains automatic index for missing table '{}': indexes={:?}",
                    automatic_index.0, automatic_index.1
                ))
            })?;
            let mut automatic_indexes = automatic_index.1;
            automatic_indexes.reverse(); // reverse so we can pop() without shifting array elements, while still processing in left-to-right order

            // we must process unique_sets in this exact order in order to emit automatic indices schema entries in the same order
            let mut pk_index_added = false;
            for unique_set in &table.unique_sets {
                if unique_set.is_primary_key {
                    assert!(
                        table.primary_key_columns.len() == unique_set.columns.len(),
                        "trying to add a {}-column primary key index for table {}, but the table has {} primary key columns",
                        unique_set.columns.len(),
                        table.name.key(),
                        table.primary_key_columns.len()
                    );
                    // Add composite primary key index
                    assert!(
                        !pk_index_added,
                        "trying to add a second primary key index for table {}",
                        table.name.key()
                    );
                    pk_index_added = true;

                    if unique_set.columns.len() == 1 {
                        let col_name = &unique_set.columns.first().unwrap().name;
                        let Some((_, column)) = table.get_column(col_name) else {
                            return Err(LimboError::UndefinedColumn(format!(
                                "Column {col_name} not found in table {}",
                                table.name.key()
                            )));
                        };
                        if column.is_rowid_alias() {
                            // rowid alias, no index needed
                            continue;
                        }
                    }

                    if let Some(index_entry) = automatic_indexes.pop() {
                        self.add_index(
                            namespace,
                            Arc::new(Index::automatic_from_primary_key(
                                table.as_ref(),
                                index_entry,
                                unique_set.columns.len(),
                                unique_set.conflict_clause,
                                &unique_set.columns,
                                unique_set.constraint_name.clone(),
                                dialect.typer(Some(self)),
                            )?),
                        )?;
                    } else if mvcc_enabled {
                        // In MVCC mode, automatic indices might not be fully populated yet during recovery
                        // Skip creating this index - it will be added later when its schema row is processed
                        continue;
                    } else {
                        return Err(LimboError::InternalError(format!(
                            "Missing automatic index entry for primary key on table {}",
                            table.name.key()
                        )));
                    }
                } else {
                    // Add composite unique index
                    let mut column_indices_and_sort_orders =
                        Vec::try_with_capacity_ext(unique_set.columns.len())?;
                    for unique_column in unique_set.columns.iter() {
                        let Some((pos_in_table, _)) = table.get_column(&unique_column.name) else {
                            return Err(crate::LimboError::UndefinedColumn(format!(
                                "Column {} not found in table {}",
                                unique_column.name,
                                table.name.key()
                            )));
                        };
                        column_indices_and_sort_orders
                            .push_within_capacity((pos_in_table, unique_column.sort_order))
                            .expect("unique columns vector was preallocated to its input length");
                    }
                    if let Some(index_entry) = automatic_indexes.pop() {
                        self.add_index(
                            namespace,
                            Arc::new(Index::automatic_from_unique(
                                table.as_ref(),
                                index_entry,
                                column_indices_and_sort_orders,
                                unique_set.conflict_clause,
                                &unique_set.columns,
                                unique_set.constraint_name.clone(),
                                dialect.typer(Some(self)),
                            )?),
                        )?;
                    } else if mvcc_enabled {
                        // In MVCC mode, automatic indices might not be fully populated yet during recovery
                        // Skip creating this index - it will be added later when its schema row is processed
                        continue;
                    } else {
                        return Err(LimboError::InternalError(format!(
                            "Missing automatic index entry for UNIQUE constraint on table {}",
                            table.name.key()
                        )));
                    }
                }
            }

            // In MVCC mode during recovery, not all automatic index schema rows might be visible yet
            // during incremental schema reparsing, so we may have extra entries
            if !mvcc_enabled && !automatic_indexes.is_empty() {
                return Err(LimboError::Corrupt(format!(
                    "{} automatic index(es) of sqlite_schema have no PRIMARY KEY or UNIQUE constraint to belong to",
                    automatic_indexes.len()
                )));
            }
        }

        // SQLite makes the automatic indexes of a table when it reads the
        // table row, before any CREATE INDEX row. add_index puts each new index
        // first, so this order gives the index order of SQLite, and a conflict
        // error names the same index.
        for unparsed_sql_from_index in from_sql_indexes {
            let (namespace, table_name) = self.demangle_name(&unparsed_sql_from_index.table_name);
            let table = self.get_btree_table(namespace, table_name).ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "sqlite_schema contains index for missing table '{}': rootpage={} sql={}",
                    unparsed_sql_from_index.table_name,
                    unparsed_sql_from_index.root_page,
                    unparsed_sql_from_index.sql
                ))
            })?;
            let mut index = Index::from_sql(
                dialect,
                syms,
                &unparsed_sql_from_index.sql,
                unparsed_sql_from_index.root_page,
                table.as_ref(),
                self,
            )?;
            let index_name = self.demangle_name(index.name.as_str()).1.to_string();
            index.name = Ident::with_rules(index_name, self.ident_rules);
            index.table_name = table.name.key();
            self.add_index(namespace, Arc::new(index))?;
        }
        Ok(())
    }

    fn order_persisted_views(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        view_info: HashMap<String, StoredView>,
    ) -> Result<Vec<(String, StoredView)>> {
        let mut view_info = view_info;
        let keys = view_info.keys().cloned().collect::<HashSet<_>>();
        let mut dependents: HashMap<String, Vec<String>> = HashMap::default();

        for (view_key, (namespace, sql, _)) in &view_info {
            let cmd = crate::dialect::parse_statement(dialect, sql)?.ok_or_else(|| {
                LimboError::Corrupt(format!("view {view_key} has an empty schema definition"))
            })?;
            let select = match cmd {
                Cmd::Stmt(
                    Stmt::CreateMaterializedView { select, .. } | Stmt::CreateView { select, .. },
                ) => select,
                _ => {
                    return Err(LimboError::Corrupt(format!(
                        "view {view_key} has a non-view schema definition"
                    )))
                }
            };
            for (table_namespace, table_name) in
                self.materialized_view_dependencies(*namespace, &select)
            {
                let dependency = mangle_name(table_namespace, &table_name);
                if keys.contains(&dependency) {
                    dependents
                        .entry(dependency)
                        .or_insert_with(|| vec![])
                        .push(view_key.clone());
                }
            }
        }

        let order = dependency_order(&keys, |view_key| {
            dependents.get(view_key).into_iter().flatten().cloned()
        })?
        .ok_or_else(|| LimboError::Corrupt("circular view dependency in schema".to_string()))?;
        order
            .into_iter()
            .map(|key| {
                let info = view_info
                    .remove(&key)
                    .expect("dependency_order returns each view key once");
                (key, info)
            })
            .try_collect::<Vec<_>>()
            .map_err(Into::into)
    }

    /// Populate deferred ordinary and materialized views parsed from the schema.
    /// Builds the views the loader met in dependency order, keyed by their view
    /// keys, with the namespace, SQL text and root page of each.
    fn populate_views(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        views: UnbuiltViews,
    ) -> Result<()> {
        let UnbuiltViews {
            view_info,
            dbsp_state_roots,
            dbsp_state_index_roots,
        } = views;
        for (view_key, (namespace, sql, main_root)) in
            self.order_persisted_views(dialect, view_info)?
        {
            let view_name = self.demangle_name(&view_key).1.to_string();
            if let Some(Cmd::Stmt(Stmt::CreateView {
                columns, select, ..
            })) = crate::dialect::parse_statement(dialect, &sql)?
            {
                self.populate_view(namespace, view_name, sql, &columns, select)?;
                continue;
            }

            // The marker is mandatory even when the circuit has no stateful
            // operators, so absence and mismatched operator storage are both
            // incompatible.
            if !self.has_compatible_materialized_view_storage(NamespaceId::ROOT, &view_key) {
                tracing::warn!(
                    "Materialized view '{}' was created with an incompatible storage version; \
                     DROP and recreate it",
                    view_name
                );
                self.namespace_mut(namespace)
                    .view_maps_mut()
                    .incompatible_views
                    .insert(view_name.clone());
            }
            // Register each DBSP state table's primary-key index so lookups
            // and integrity check can use it; its columns (and collations)
            // come from the state table's PRIMARY KEY. Reconstruct the index
            // for every node-owned state table, whatever storage version it
            // was written with: an incompatible (mismatched) version still
            // owns a real btree that integrity_check and DROP VIEW must see.
            let state_keys: Vec<String> = dbsp_state_index_roots
                .keys()
                .filter(|k| crate::incremental::view::state_key_belongs_to_view(k, &view_key))
                .cloned()
                .try_collect()?;
            for key in state_keys {
                let index_root = dbsp_state_index_roots.get(&key).copied().unwrap_or(0);
                let table_root = dbsp_state_roots.get(&key).copied().unwrap_or(0);
                if index_root == 0 || table_root == 0 {
                    continue;
                }
                // Find the state table by its root page instead of
                // reconstructing its name with the current circuit version:
                // an older, incompatible version is named with its own
                // (different) version number.
                let state_table = self
                    .namespace(NamespaceId::ROOT)
                    .tables
                    .values()
                    .find_map(|t| t.btree().filter(|bt| bt.root_page == table_root));
                if let Some(state_table) = state_table {
                    let mut index = create_dbsp_state_index(index_root, &state_table)?;
                    index.name =
                        Ident::internal(format!("sqlite_autoindex_{}_1", state_table.name.key()));
                    if let Err(e) = self.add_index(NamespaceId::ROOT, std::sync::Arc::new(index)) {
                        if !matches!(e, LimboError::DuplicateTable(_)) {
                            return Err(e);
                        }
                    }
                }
            }

            let cmd = crate::dialect::parse_statement(dialect, &sql)?.ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "materialized view {view_name} has an empty schema definition"
                ))
            })?;
            let Cmd::Stmt(Stmt::CreateMaterializedView { select, .. }) = cmd else {
                return Err(LimboError::Corrupt(format!(
                    "materialized view {view_name} has a non-view schema definition"
                )));
            };
            let referenced_tables = self.materialized_view_dependencies(namespace, &select);
            let incompatible_dependency = referenced_tables
                .iter()
                .find(|(table_namespace, table_name)| {
                    self.namespace(*table_namespace)
                        .view_maps()
                        .incompatible_views
                        .contains(table_name)
                })
                .cloned();
            if let Some((_, dependency)) = incompatible_dependency {
                tracing::warn!(
                    "Materialized view '{}' depends on incompatible materialized view '{}'; \
                     DROP and recreate both views",
                    view_name,
                    dependency
                );
                self.namespace_mut(namespace)
                    .view_maps_mut()
                    .incompatible_views
                    .insert(view_name.clone());
            }

            // An incompatible view has no live table descriptor, but its
            // dependency metadata must remain so DML is rejected with the
            // actionable DROP-and-recreate error rather than silently losing
            // maintenance.
            if self
                .namespace(namespace)
                .view_maps()
                .incompatible_views
                .contains(&view_name)
            {
                self.namespace_mut(namespace)
                    .view_maps_mut()
                    .incompatible_materialized_view_roots
                    .insert(view_name.clone(), main_root);
                for (table_namespace, table_name) in &referenced_tables {
                    self.add_materialized_view_dependency(*table_namespace, table_name, &view_key);
                }
                continue;
            }

            // Create the IncrementalView with all root pages
            let incremental_view =
                IncrementalView::from_sql(dialect, &sql, self, main_root, namespace)?;

            // Create a BTreeTable for the materialized view
            let cols = incremental_view.column_schema.flat_columns()?;
            let logical_to_physical_map =
                BTreeTable::build_logical_to_physical_map(self.ident_rules, &cols, &[], true);
            let has_generated_columns = cols.iter().any(Column::is_generated);
            let table = Arc::new(Table::BTree(Arc::new(BTreeTable {
                name: Ident::with_rules(view_name.clone(), self.ident_rules),
                root_page: main_root,
                columns: cols,
                primary_key_columns: vec![],
                primary_key_placement: None,
                has_rowid: true,
                is_strict: false,
                has_autoincrement: false,
                foreign_keys: vec![],
                check_constraints: vec![],
                rowid_alias_conflict_clause: None,
                primary_key_constraint_name: None,
                unique_sets: vec![],
                has_virtual_columns: false,
                has_generated_columns,
                logical_to_physical_map,
                schema_order: None,
                column_dependencies: Default::default(),
            })));

            self.add_materialized_view(namespace, incremental_view, table);

            // Register dependencies regardless of compatibility
            for (table_namespace, table_name) in &referenced_tables {
                self.add_materialized_view_dependency(*table_namespace, table_name, &view_key);
            }
        }
        Ok(())
    }

    /// Builds an ordinary view after its source relations and namespaces are known.
    fn populate_view(
        &mut self,
        namespace: NamespaceId,
        name: String,
        sql: String,
        column_names: &[ast::IndexedColumn],
        select: ast::Select,
    ) -> Result<()> {
        let mut columns = view::extract_view_columns(namespace, &select, self)?;
        columns.rename_columns(column_names);
        let view = View::new(
            name,
            sql,
            select,
            columns.flat_columns()?,
            column_names
                .iter()
                .map(|column| column.col_name.as_str().to_string())
                .try_collect()?,
        );
        self.add_view(namespace, view)
    }

    /// Every name a materialized view's dependency must be registered under:
    /// the tables its query reads (including tables read only inside
    /// subqueries, see [view::referenced_tables]), with each
    /// plain `VIEW` among them expanded recursively, since a view can itself
    /// select from another view, down to the real tables it reads. A write
    /// only ever lands on a real table, so if a dependency were left naming
    /// just a plain view, a write to the view's own underlying table would
    /// never look up the materialized view and maintenance would silently
    /// never run (#3655); keeping the plain view's own name in the result
    /// too is what lets `DROP VIEW` on it be rejected instead of leaving the
    /// materialized view silently stale. Cycles (only reachable if two plain
    /// views reference each other, which `CREATE VIEW` does not itself
    /// reject since a view's target need not exist yet) stop expanding
    /// rather than recursing forever; a materialized view actually built on
    /// top of such views would already fail earlier, when its query runs.
    /// The tables that a materialized view of `namespace` with body
    /// `select` reads, with their namespaces, through the regular views it
    /// reads. A name written without a namespace is in `namespace`; `main`
    /// names the root namespace; another name names a namespace.
    fn materialized_view_dependencies(
        &self,
        namespace: NamespaceId,
        select: &ast::Select,
    ) -> Vec<(NamespaceId, String)> {
        fn expand(
            schema: &Schema,
            namespace: NamespaceId,
            name: &str,
            seen: &mut HashSet<(NamespaceId, String)>,
            out: &mut Vec<(NamespaceId, String)>,
        ) {
            let name = normalize_ident(schema.ident_rules(), name);
            if !seen.insert((namespace, name.clone())) {
                return;
            }
            if let Some(view) = schema.get_view(namespace, &name) {
                for (dependency_namespace, dependency) in
                    schema.referenced_tables_of(namespace, &view.select_stmt)
                {
                    expand(schema, dependency_namespace, &dependency, seen, out);
                }
            }
            out.push((namespace, name));
        }
        let mut seen = HashSet::default();
        let mut out = vec![];
        for (table_namespace, table_name) in self.referenced_tables_of(namespace, select) {
            expand(self, table_namespace, &table_name, &mut seen, &mut out);
        }
        out
    }

    /// The tables `select` reads, with the namespace each resolves to when
    /// the select is the body of a view of `namespace`. A table of a
    /// namespace the schema does not know is left out.
    pub fn referenced_tables_of(
        &self,
        namespace: NamespaceId,
        select: &ast::Select,
    ) -> Vec<(NamespaceId, String)> {
        let mut tables = vec![];
        for (qualifier, name) in view::referenced_tables(self.ident_rules, select) {
            let table_namespace = match qualifier.as_deref() {
                None => namespace,
                Some("main") => NamespaceId::ROOT,
                Some(qualifier) => match self.namespace_named(qualifier) {
                    Some(table_namespace) => table_namespace,
                    None => continue,
                },
            };
            tables.push((table_namespace, name));
        }
        tables
    }

    /// Load the CREATE TYPE statements `type_sqls`, then populate materialized
    /// views and then indices from rows collected while loading or reparsing
    /// `sqlite_schema`.
    ///
    /// Types must be loaded before indices: an index key column copies the
    /// order of its table column's type when the index is built, and a table
    /// column only knows its type once the type is loaded.
    ///
    /// Materialized views must be populated before indices: a materialized
    /// view's backing btree is only registered as a table here, and CREATE
    /// INDEX on a materialized view stores an index row naming the view like
    /// any other table. Indexing it first would fail to find that table and
    /// report the schema as corrupt.
    pub(crate) fn populate_types_views_then_indices(
        &mut self,
        dialect: &Arc<dyn crate::dialect::Dialect>,
        syms: &SymbolTable,
        type_sqls: &[String],
        unbuilt: UnbuiltViewsAndIndexes,
        mvcc_enabled: bool,
    ) -> Result<()> {
        let UnbuiltViewsAndIndexes {
            from_sql_indexes,
            automatic_indices,
            views,
        } = unbuilt;
        if !self.custom_types_enabled {
            self.refuse_custom_types()?;
        }
        if !type_sqls.is_empty() {
            self.load_type_definitions(&**dialect, type_sqls)?;
        }
        if !self.namespace_names_loaded && !views.view_info.is_empty() {
            // A view body names tables by their namespace, so the views wait
            // for the names of the namespaces. No index is on a view: CREATE
            // INDEX refuses views.
            let pending = self.pending_views.get_or_insert_with(Box::default);
            pending.view_info.extend(views.view_info);
            pending.dbsp_state_roots.extend(views.dbsp_state_roots);
            pending
                .dbsp_state_index_roots
                .extend(views.dbsp_state_index_roots);
            self.populate_indices(
                &**dialect,
                syms,
                from_sql_indexes,
                automatic_indices,
                mvcc_enabled,
            )?;
            return self.bind_schema_expressions(dialect, syms, None);
        }
        self.populate_views(&**dialect, views)?;
        self.populate_indices(
            &**dialect,
            syms,
            from_sql_indexes,
            automatic_indices,
            mvcc_enabled,
        )?;
        self.bind_schema_expressions(dialect, syms, None)
    }

    /// Changes the B-tree table `table_name` and its indexes with `change`,
    /// then binds again their generated columns, CHECK constraints and index
    /// expressions. ALTER TABLE changes the columns of a table only through
    /// this method, so a statement never sees a schema expression of the
    /// table that is not bound, or that is bound to the old columns. RENAME
    /// TO does not use it: a bound expression names its table as SELF_TABLE,
    /// so a new table name does not change it.
    #[turso_macros::spec(
        ensures: |out| out.is_err() || self.table_expressions_bound(namespace, table_name),
    )]
    pub(crate) fn alter_table<T>(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
        dialect: &Arc<dyn crate::dialect::Dialect>,
        syms: &SymbolTable,
        change: impl FnOnce(&mut BTreeTable, &mut [Arc<Index>]) -> Result<T>,
    ) -> Result<T> {
        let table_name = self.normalize_table_lookup_name(table_name);
        let objects = self.namespace_mut(namespace);
        let table = objects
            .tables
            .get_mut(&*table_name)
            .expect("table being altered should be in schema");
        let Table::BTree(btree) = Arc::make_mut(table) else {
            panic!("only btree tables can be altered");
        };
        let btree = Arc::make_mut(btree);
        let indexes = objects
            .indexes
            .of_table_mut(&table_name)
            .unwrap_or_default();
        let result = change(btree, indexes)?;
        for check in &mut btree.check_constraints {
            check.bound = None;
        }
        for column in &mut btree.columns {
            if let GeneratedType::Virtual { bound, .. } | GeneratedType::Stored { bound, .. } =
                &mut column.generated_type
            {
                *bound = None;
            }
        }
        for index in indexes {
            Arc::make_mut(index).bound = None;
        }
        self.bind_schema_expressions(dialect, syms, Some((namespace, &table_name)))?;
        Ok(result)
    }

    /// Whether the CHECK constraints, the generated columns and the index
    /// expressions of the B-tree table `table_name` are all bound.
    #[cfg(anodized_panic)]
    fn table_expressions_bound(&self, namespace: NamespaceId, table_name: &str) -> bool {
        let Some(table) = self.get_btree_table(namespace, table_name) else {
            return false;
        };
        table.check_constraints.iter().all(|c| c.bound.is_some())
            && table.columns().iter().all(|c| {
                !matches!(
                    c.generated_type(),
                    GeneratedType::Virtual { bound: None, .. }
                        | GeneratedType::Stored { bound: None, .. }
                )
            })
            && self
                .get_indices(namespace, table_name)
                .all(|index| index.bound.is_some() || !index.has_expressions())
    }

    /// Binds each generated column, CHECK constraint, column DEFAULT, index
    /// expression and partial index WHERE clause that is not bound yet, as
    /// SQLite's sqlite3ResolveSelfReference does when it reads the schema. Each is bound
    /// one time, and each statement that uses it uses the bound expression. As
    /// in SQLite while init.busy is set, a call of an unknown function is not
    /// an error. Each other error fails the pass with SQLite's "malformed
    /// database schema" message, because SQLite does not load such a schema.
    /// When `only` names a table, the pass looks only at that table and its
    /// indexes, so one ALTER TABLE does not walk the whole schema.
    fn bind_schema_expressions(
        &mut self,
        dialect: &Arc<dyn crate::dialect::Dialect>,
        syms: &SymbolTable,
        only: Option<(NamespaceId, &str)>,
    ) -> Result<()> {
        type Checks = Vec<Option<Expr>>;
        // The position of each generated column, and its bound expression.
        type GeneratedColumns = Vec<(usize, Expr)>;
        let mut bound_checks: Vec<(NamespaceId, Arc<str>, Checks)> = vec![];
        let mut bound_generated: Vec<(NamespaceId, Arc<str>, GeneratedColumns)> = vec![];
        let mut bound_defaults: Vec<(NamespaceId, Arc<str>, GeneratedColumns)> = vec![];
        let mut bound_indexes: Vec<(NamespaceId, String, usize, BoundIndexExpressions)> = vec![];
        {
            let database_schemas = RwLock::new(HashMap::default());
            let temp_database = RwLock::new(None);
            let attached_databases = RwLock::new(crate::DatabaseCatalog::new());
            let qualifiers = crate::Qualifiers::default();
            let resolver = crate::translate::emitter::Resolver::new(
                self,
                &database_schemas,
                &temp_database,
                &attached_databases,
                &qualifiers,
                syms,
                self.custom_types_enabled,
                crate::translate::emitter::DoubleQuotedDml::Enabled,
                dialect.clone(),
                None,
                crate::security::roles::RoleId::SUPERUSER,
                crate::statement::StatementOrigin::InternalHelper,
            );
            // `name` is the name of the schema row that holds the expression.
            let bind = |expr: &Expr,
                        table: &Table,
                        id: NamespaceId,
                        kind: SelfReference,
                        name: &str|
             -> Result<Expr> {
                let mut expr = expr.clone();
                let namespace = crate::namespace::NamespaceRef {
                    database_id: crate::MAIN_DB_ID,
                    id,
                };
                bind_stored_self_reference(&mut expr, table, namespace, kind, &resolver).map_err(
                    |err| {
                        LimboError::Corrupt(format!("malformed database schema ({name}) - {err}"))
                    },
                )?;
                Ok(expr)
            };
            let bind_generated = |expr: &Expr,
                                  table: &Table,
                                  column: usize,
                                  id: NamespaceId,
                                  name: &str|
             -> Result<Expr> {
                let mut expr = expr.clone();
                let namespace = crate::namespace::NamespaceRef {
                    database_id: crate::MAIN_DB_ID,
                    id,
                };
                crate::translate::expr::bind_stored_generated_column(
                    &mut expr, table, column, namespace, &resolver,
                )
                .map_err(|err| {
                    LimboError::Corrupt(format!("malformed database schema ({name}) - {err}"))
                })?;
                Ok(expr)
            };
            // FIXME(pg-fmgr-sql): binds a DEFAULT and its SQL function bodies once, with no role.
            // PostgreSQL binds each body at each call, as the caller. Bind per statement instead.
            let bind_default = |expr: &Expr, column: &Column, name: &str| -> Result<Expr> {
                let mut expr = expr.clone();
                crate::translate::expr::bind_column_default(
                    &mut expr,
                    crate::translate::expr::DefaultBind::Stored,
                    column,
                    &resolver,
                )
                .map_err(|err| {
                    LimboError::Corrupt(format!("malformed database schema ({name}) - {err}"))
                })?;
                Ok(expr)
            };
            let binds_defaults = resolver.catalog.dialect.binds_names_at_create();
            let skip = |id: NamespaceId, name: &str| only.is_some_and(|o| o != (id, name));
            for (&id, namespace) in &self.namespaces {
                for (name, table) in &namespace.tables {
                    if skip(id, name) {
                        continue;
                    }
                    let Some(btree) = table.btree() else {
                        continue;
                    };
                    // As in SQLite's sqlite3EndTable, the CHECK constraints
                    // are bound before the generated columns.
                    if btree.check_constraints.iter().any(|c| c.bound.is_none()) {
                        let checks = btree
                            .check_constraints
                            .iter()
                            .map(|c| match c.bound {
                                Some(_) => Ok(None),
                                None => {
                                    let kind = SelfReference::Check;
                                    bind(&c.expr, table, id, kind, btree.name.as_str()).map(Some)
                                }
                            })
                            .try_collect::<Result<_>>()??;
                        bound_checks.push((id, name.clone(), checks));
                    }
                    if binds_defaults {
                        let defaults = btree
                            .columns()
                            .iter()
                            .enumerate()
                            .filter(|(_, column)| column.default_bound.is_none())
                            .filter_map(|(pos, column)| {
                                Some((pos, column, column.default.as_deref()?))
                            })
                            .map(|(pos, column, expr)| {
                                bind_default(expr, column, btree.name.as_str()).map(|e| (pos, e))
                            })
                            .try_collect::<Result<Vec<_>>>()??;
                        if !defaults.is_empty() {
                            bound_defaults.push((id, name.clone(), defaults));
                        }
                    }
                    // Most tables have no generated column. The flag skips
                    // them without a read of their columns, which are in
                    // other cache lines than the table.
                    if !btree.has_generated_columns() {
                        continue;
                    }
                    let generated = btree
                        .columns()
                        .iter()
                        .enumerate()
                        .filter_map(|(pos, column)| match column.generated_type() {
                            GeneratedType::Virtual { expr, bound: None }
                            | GeneratedType::Stored { expr, bound: None } => Some((pos, expr)),
                            _ => None,
                        })
                        .map(|(pos, expr)| {
                            bind_generated(expr, table, pos, id, btree.name.as_str())
                                .map(|e| (pos, e))
                        })
                        .try_collect::<Result<Vec<_>>>()??;
                    if !generated.is_empty() {
                        bound_generated.push((id, name.clone(), generated));
                    }
                }
                for (table_name, indexes) in namespace.indexes.by_table() {
                    if skip(id, table_name) {
                        continue;
                    }
                    for (pos, index) in indexes.iter().enumerate() {
                        if index.bound.is_some() || !index.has_expressions() {
                            continue;
                        }
                        let Some(table) = namespace.tables.get(table_name.as_str()) else {
                            continue;
                        };
                        let name = index.name.as_str();
                        // As in SQLite's sqlite3CreateIndex, the WHERE clause
                        // is bound before the indexed terms.
                        let where_clause = index
                            .where_clause
                            .as_deref()
                            .map(|expr| {
                                bind(expr, table, id, SelfReference::PartialIndexWhere, name)
                            })
                            .transpose()?;
                        let keys = index
                            .columns
                            .iter()
                            .map(|c| {
                                c.expression()
                                    .map(|expr| {
                                        bind(expr, table, id, SelfReference::IndexExpression, name)
                                    })
                                    .transpose()
                            })
                            .try_collect::<Result<Vec<_>>>()??;
                        let btree = table
                            .btree()
                            .expect("an index with key expressions is on a B-tree table");
                        for (column, key) in index.columns.iter().zip(&keys) {
                            crate::translate::index::check_typed_index_key(
                                column,
                                key.as_ref(),
                                &btree,
                                &resolver,
                            )?;
                        }
                        bound_indexes.push((
                            id,
                            table_name.clone(),
                            pos,
                            BoundIndexExpressions { keys, where_clause },
                        ));
                    }
                }
            }
        }
        for (id, name, checks) in bound_checks {
            let namespace = self
                .namespaces
                .get_mut(&id)
                .expect("namespace was read above");
            let table = namespace
                .tables
                .get_mut(&name)
                .expect("table was read above");
            let Table::BTree(btree) = Arc::make_mut(table) else {
                unreachable!("only a B-tree table has CHECK constraints");
            };
            let btree = Arc::make_mut(btree);
            for (check, bound) in btree.check_constraints.iter_mut().zip(checks) {
                if bound.is_some() {
                    check.bound = bound;
                }
            }
        }
        for (id, name, generated) in bound_generated {
            let table = self
                .namespaces
                .get_mut(&id)
                .and_then(|namespace| namespace.tables.get_mut(&name))
                .expect("table was read above");
            let Table::BTree(btree) = Arc::make_mut(table) else {
                unreachable!("only a B-tree table has generated columns");
            };
            let mut columns = Arc::make_mut(btree).columns_mut();
            for (pos, expr) in generated {
                if let GeneratedType::Virtual { bound, .. } | GeneratedType::Stored { bound, .. } =
                    &mut columns[pos].generated_type
                {
                    *bound = Some(Box::new(expr));
                }
            }
        }
        for (id, name, defaults) in bound_defaults {
            let table = self
                .namespaces
                .get_mut(&id)
                .and_then(|namespace| namespace.tables.get_mut(&name))
                .expect("table was read above");
            let Table::BTree(btree) = Arc::make_mut(table) else {
                unreachable!("only a B-tree table has column defaults");
            };
            let mut columns = Arc::make_mut(btree).columns_mut();
            for (pos, expr) in defaults {
                columns[pos].default_bound = Some(Box::new(expr));
            }
        }
        for (id, table_name, pos, bound) in bound_indexes {
            let namespace = self
                .namespaces
                .get_mut(&id)
                .expect("namespace was read above");
            let indexes = namespace
                .indexes
                .of_table_mut(&table_name)
                .expect("index was read above");
            Arc::make_mut(&mut indexes[pos]).bound = Some(bound);
        }
        // A schema load and each ALTER TABLE end here, so debug builds check
        // here that no change of the indexes skipped the index name map.
        for namespace in self.namespaces.values() {
            namespace.indexes.debug_assert_maps_agree();
        }
        Ok(())
    }

    /// Refuse a schema that uses custom types when they are not enabled.
    /// Without them, a custom-type column would be read as its stored bytes,
    /// and an index on it would be read and written in a different order
    /// than the one it was built in.
    fn refuse_custom_types(&self) -> Result<()> {
        if self.has_table(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME) {
            return Err(LimboError::ParseError(format!(
                "the database has a table of custom types (made by CREATE TYPE). {CUSTOM_TYPES_REMOVED_ADVICE}"
            )));
        }
        for table in self.all_tables() {
            let Some(btree) = table.btree().filter(|btree| btree.is_strict) else {
                continue;
            };
            if let Some(column) = btree
                .columns
                .iter()
                .find(|column| column.is_array() || !is_builtin_strict_type(&column.ty_str))
            {
                return Err(LimboError::ParseError(format!(
                    "column {}.{} has a custom type. {CUSTOM_TYPES_REMOVED_ADVICE}",
                    btree.name.key(),
                    column.name.as_str()
                )));
            }
        }
        Ok(())
    }

    /// Yield (backing_table_name, sequence_name) for every backing table
    /// currently in the schema. Shared shape for the SQL-based descriptor
    /// loader in `Connection` so the prefix-strip lives in one place.
    pub(crate) fn sequence_backing_table_names(&self) -> Vec<(String, String)> {
        self.namespace(NamespaceId::ROOT)
            .tables
            .keys()
            .filter_map(|name| {
                let seq_name = name.strip_prefix(SEQ_BACKING_TABLE_PREFIX)?;
                Some((name.to_string(), seq_name.to_string()))
            })
            .try_collect()
            .expect(crate::alloc::ALLOC_ERR_MSG)
    }

    fn sequence_backing_tables(&self) -> Vec<SequenceBackingTableSource> {
        self.namespace(NamespaceId::ROOT)
            .tables
            .iter()
            .filter_map(|(name, table)| {
                let bt = table.btree()?;
                let sequence_name = name.strip_prefix(SEQ_BACKING_TABLE_PREFIX)?.to_string();
                Some(SequenceBackingTableSource {
                    sequence_name,
                    root_page: bt.root_page,
                    num_columns: bt.columns().len(),
                })
            })
            .try_collect()
            .expect(crate::alloc::ALLOC_ERR_MSG)
    }

    fn read_sequence_metadata(record: &ImmutableRecord) -> Option<SequenceMetadata> {
        let mut values = [0i64; 6];
        for (i, value) in values.iter_mut().enumerate() {
            match record.get_value(i + 1) {
                Ok(ValueRef::Numeric(crate::numeric::Numeric::Integer(v))) => {
                    *value = v;
                }
                _ => return None,
            }
        }
        let [_is_called, start, increment, min, max, cycle] = values;
        Some(SequenceMetadata {
            start,
            increment,
            min,
            max,
            cycle: cycle != 0,
        })
    }

    fn install_sequence_descriptor(
        &mut self,
        sequence_name: &str,
        metadata: SequenceMetadata,
    ) -> crate::Result<()> {
        let normalized_name = normalize_ident(self.ident_rules, sequence_name);
        let (namespace, name) = self.demangle_name(&normalized_name);
        let seq = Sequence::new(
            name.to_string(),
            Some(metadata.start),
            Some(metadata.increment),
            Some(metadata.min),
            Some(metadata.max),
            metadata.cycle,
        )
        .map_err(|err| {
            LimboError::Corrupt(format!(
                "internal sequence backing table for \"{sequence_name}\" \
                 has invalid persisted metadata \
                 (start={}, increment={}, min={}, max={}, cycle={}): {err}",
                metadata.start, metadata.increment, metadata.min, metadata.max, metadata.cycle,
            ))
        })?;
        self.add_namespace_of_object(namespace);
        self.namespace_mut(namespace)
            .sequences
            .insert(name.to_string(), std::sync::Arc::new(seq));
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    pub fn handle_schema_row(
        &mut self,
        ty: &str,
        name: &str,
        table_name: &str,
        root_page: i64,
        maybe_sql: Option<&str>,
        syms: &SymbolTable,
        unbuilt: &mut UnbuiltViewsAndIndexes,
        // Resolves an attached database name (case-insensitive) to its
        // connection-local database id. Used when reparsing temp trigger
        // SQL that qualifies its target with an attached db name like
        // `CREATE TEMP TRIGGER tr ON aux.x ...`. Callers without a
        // connection (tests, offline schema loading) can pass
        // `&|_| None`; unresolvable names become `Some(INVALID_DB_ID)`
        // so the trigger never fires against a real db.
        resolve_attached_db: &dyn Fn(&str) -> Option<usize>,
        dialect: &dyn crate::dialect::Dialect,
    ) -> Result<()> {
        let rules = self.ident_rules;
        match ty {
            "table" => {
                let sql = maybe_sql.expect("sql should be present for table");
                // In the SQLite file format a `type='table'` row describes a
                // virtual table iff its rootpage is 0: virtual tables have no
                // B-tree, while every real table stores a nonzero root (MVCC
                // uses negative logical ids, which are still B-tree tables).
                // Classify on the root page before touching the SQL text so
                // only the B-tree arm needs to parse the row's stored SQL.
                if root_page == 0 {
                    let create_vtab = match crate::dialect::parse_statement(dialect, sql)? {
                        Some(Cmd::Stmt(Stmt::CreateVirtualTable(create_vtab))) => create_vtab,
                        other => {
                            return Err(LimboError::Corrupt(format!(
                                "sqlite_schema table row {name} with root page 0 has unexpected SQL {sql:?}: parsed as {other:?}"
                            )));
                        }
                    };

                    // a virtual table is found in the sqlite_schema, but it's no
                    // longer in the in-memory schema. We need to recreate it if
                    // the module is loaded in the symbol table.
                    let vtab = if let Some(vtab) = syms.vtabs.get(name) {
                        vtab.clone()
                    } else {
                        // Like SQLite, the module receives the argument text exactly
                        // as written, the same as when the table was created.
                        let args = create_vtab
                            .args
                            .into_iter()
                            .map(crate::Value::from_text)
                            .collect();
                        crate::VirtualTable::table(
                            dialect,
                            Some(name),
                            create_vtab.module_name.as_str(),
                            args,
                            syms,
                        )?
                    };
                    self.add_virtual_table(NamespaceId::ROOT, vtab)?;
                } else {
                    let mut table = dialect.parse_table_sql(sql, root_page)?;
                    let (namespace, table_name_len) = {
                        let stored_name = table.name.key();
                        let (namespace, table_name) = self.demangle_name(&stored_name);
                        (namespace, table_name.len())
                    };
                    if !namespace.is_root() {
                        // The written name ends with the name of the table, in
                        // the case that CREATE TABLE wrote.
                        let written = table.name.as_str();
                        table.name = Ident::with_rules(
                            written[written.len() - table_name_len..].to_string(),
                            self.ident_rules,
                        );
                        self.add_namespace_of_object(namespace);
                    }
                    let table_name = table.name.key();
                    // Detect sequence-backing tables by name prefix.
                    // Just add the table (for B-tree access); sequences are created by
                    // AddSequence at CREATE time or initialize_sequences at open time.
                    if table_name.starts_with(SEQ_BACKING_TABLE_PREFIX) {
                        self.add_btree_table(NamespaceId::ROOT, Arc::new(table))?;
                        return Ok(());
                    }

                    // Check if this is a DBSP state table
                    if let Some(suffix) = table_name.strip_prefix(DBSP_TABLE_PREFIX) {
                        // Extract version and view name from __turso_internal_dbsp_state_v<version>_<viewname>

                        // Parse version and view name (format: "<version>_<viewname>")
                        if let Some(underscore_pos) = suffix.find('_') {
                            let version_str = &suffix[..underscore_pos];
                            let view_name = &suffix[underscore_pos + 1..];

                            // Record the root regardless of version. A mismatched
                            // version still owns a real btree that integrity_check
                            // and DROP VIEW must be able to find; incompatibility
                            // is tracked separately (dbsp_storage_version_mismatch)
                            // and still makes populate_views refuse to
                            // wire the view up for live maintenance.
                            if let Ok(stored_version) = version_str.parse::<u32>() {
                                unbuilt
                                    .views
                                    .dbsp_state_roots
                                    .insert(view_name.to_string(), root_page);
                                if stored_version != DBSP_CIRCUIT_VERSION {
                                    tracing::warn!(
                                        "Skipping materialized view '{}' - has version {} but current version is {}. DROP and recreate the view to use it.",
                                        view_name,
                                        stored_version,
                                        DBSP_CIRCUIT_VERSION
                                    );
                                }
                            }
                        }
                    }

                    table.resolve_types_and_domains(self)?;
                    let has_autoinc = table.has_autoincrement;
                    let tbl_name = name.to_string();
                    // The rows of `sqlite_schema` come in the order in which
                    // the tables were created, when the schema is loaded and
                    // when a statement creates a table.
                    self.last_table_schema_order += 1;
                    table.schema_order = NonZeroU64::new(self.last_table_schema_order);
                    self.add_btree_table(namespace, Arc::new(table))?;

                    // Create the hidden sequence object owned by this
                    // AUTOINCREMENT table. The `__turso_internal_autoincrement_`
                    // prefix is a sequence namespace marker, not a table name;
                    // the physical table is the corresponding
                    // `__turso_internal_seq_<sequence-name>` backing table.
                    if has_autoinc {
                        let seq_name = autoincrement_sequence_name(&tbl_name);
                        if let std::collections::hash_map::Entry::Vacant(e) = self
                            .namespace_mut(NamespaceId::ROOT)
                            .sequences
                            .entry(normalize_ident(rules, &seq_name))
                        {
                            e.insert(Arc::new(Sequence::autoincrement(seq_name)));
                        }
                    }
                }
            }
            "index" => {
                match maybe_sql {
                    Some(sql) => {
                        unbuilt.from_sql_indexes.push(UnparsedFromSqlIndex {
                            table_name: table_name.to_string(),
                            root_page,
                            sql: sql.to_string(),
                        });
                    }
                    None => {
                        // Automatic index on primary key and/or unique constraint, e.g.
                        // table|foo|foo|2|CREATE TABLE foo (a text PRIMARY KEY, b)
                        // index|sqlite_autoindex_foo_1|foo|3|
                        let index_name = name.to_string();
                        let table_name = table_name.to_string();

                        // Check if this is an index for a DBSP state table
                        if table_name.starts_with(DBSP_TABLE_PREFIX) {
                            // Extract version and view name from __turso_internal_dbsp_state_v<version>_<viewname>
                            let suffix = table_name.strip_prefix(DBSP_TABLE_PREFIX).unwrap();

                            // Parse version and view name (format: "<version>_<viewname>")
                            if let Some(underscore_pos) = suffix.find('_') {
                                let version_str = &suffix[..underscore_pos];
                                let view_name = &suffix[underscore_pos + 1..];

                                // Record the root regardless of version, for the
                                // same reason as the state table's own root above.
                                if version_str.parse::<u32>().is_ok() {
                                    unbuilt
                                        .views
                                        .dbsp_state_index_roots
                                        .insert(view_name.to_string(), root_page);
                                }
                            }
                        } else {
                            match unbuilt.automatic_indices.entry(table_name) {
                                std::collections::hash_map::Entry::Vacant(e) => {
                                    e.insert(vec![(index_name, root_page)]);
                                }
                                std::collections::hash_map::Entry::Occupied(mut e) => {
                                    e.get_mut().push((index_name, root_page));
                                }
                            }
                        }
                    }
                }
            }
            "view" => {
                use crate::ast::{Cmd, Stmt};

                let sql = maybe_sql.expect("sql should be present for view");
                let (namespace, view_name) = self.demangle_name(name);
                let view_name = view_name.to_string();
                if !namespace.is_root() {
                    self.add_namespace_of_object(namespace);
                }

                // Parse the SQL to determine if it's a regular or materialized view
                let parsed = crate::dialect::parse_statement(dialect, sql);
                if !matches!(&parsed, Ok(Some(Cmd::Stmt(_)))) {
                    // Tolerate view rows whose stored SQL no longer parses
                    // (e.g. older versions wrote view column lists without
                    // identifier quoting). The database stays usable; the
                    // name is tracked so DROP VIEW can remove the row.
                    tracing::warn!(
                        "view '{view_name}' has unparseable SQL in sqlite_schema; \
                         it is unavailable but can be removed with DROP VIEW: {sql}"
                    );
                    self.namespace_mut(namespace)
                        .view_maps_mut()
                        .broken_views
                        .insert(view_name);
                } else if let Ok(Some(Cmd::Stmt(stmt))) = parsed {
                    match stmt {
                        Stmt::CreateMaterializedView { .. } => {
                            // The view is built in a later pass, when the
                            // root pages of its hidden state tables are known.
                            // Its key is the row's name, namespace and all,
                            // normalized as the keys of its state tables are:
                            // the row keeps the case that CREATE gave the name.
                            unbuilt.views.view_info.insert(
                                normalize_ident(rules, name),
                                (namespace, sql.to_string(), root_page),
                            );
                        }
                        Stmt::CreateView {
                            view_name: _,
                            columns: column_names,
                            select,
                            ..
                        } => {
                            if !self.namespace_names_loaded {
                                // Normalized like the key of a materialized
                                // view, so the dependencies of views match.
                                unbuilt.views.view_info.insert(
                                    normalize_ident(rules, name),
                                    (namespace, sql.to_string(), root_page),
                                );
                            } else {
                                self.populate_view(
                                    namespace,
                                    view_name,
                                    sql.to_string(),
                                    &column_names,
                                    select,
                                )?;
                            }
                        }
                        _ => {}
                    }
                }
            }
            "trigger" => {
                use crate::ast::{Cmd, Stmt};

                let sql = maybe_sql.expect("sql should be present for trigger");
                let (namespace, trigger_name) = self.demangle_name(name);
                // The schema row keeps the case that CREATE TRIGGER gave the
                // name. The schema looks up triggers by normalized name.
                let trigger_name = normalize_ident(rules, trigger_name);
                if !namespace.is_root() {
                    self.add_namespace_of_object(namespace);
                }

                let Ok(Some(Cmd::Stmt(Stmt::CreateTrigger {
                    temporary,
                    if_not_exists: _,
                    trigger_name: _,
                    time,
                    event,
                    tbl_name,
                    for_each_row,
                    when_clause,
                    commands,
                }))) = crate::dialect::parse_statement(dialect, sql)
                else {
                    return Err(crate::LimboError::ParseError(format!(
                        "invalid trigger sql: {sql}"
                    )));
                };
                // Resolve the target database from the SQL qualifier:
                // CREATE TEMP TRIGGER ... ON main.tbl → target is MAIN_DB_ID
                // CREATE TEMP TRIGGER ... ON tbl     → target is None (unqualified)
                // CREATE TEMP TRIGGER ... ON aux.tbl → resolve `aux` via the
                //     attached catalog; if the name is unknown to this
                //     connection use `INVALID_DB_ID` so the trigger never
                //     fires on a mismatched db. Using `None` (the old
                //     behaviour) would treat an unresolved attached name
                //     the same as an unqualified reference, causing the
                //     trigger to fire on every table with a matching name.
                let target_database_id = tbl_name.namespace.as_ref().map(|db_name| {
                    let db = db_name.as_str();
                    if db.eq_ignore_ascii_case("main") {
                        crate::MAIN_DB_ID
                    } else if db.eq_ignore_ascii_case("temp") {
                        crate::TEMP_DB_ID
                    } else {
                        resolve_attached_db(db).unwrap_or(crate::INVALID_DB_ID)
                    }
                });
                let (_, table_name) = self.demangle_name(tbl_name.name.as_str());
                self.add_trigger(
                    namespace,
                    Trigger::new(
                        trigger_name,
                        // Store the bare (unquoted) table name. `Name::to_string()`
                        // renders the quoted form (`"t1"`), which then fails every
                        // schema lookup since `normalize_ident` does not strip quotes.
                        // This must match the bucket key used in `add_trigger` below.
                        table_name.to_string(),
                        time,
                        event,
                        for_each_row,
                        when_clause.map(|e| *e),
                        temporary,
                        target_database_id,
                        Arc::new(SqliteTriggerData {
                            sql: sql.to_string(),
                            commands,
                        }),
                    ),
                    table_name,
                )?;
            }
            // Types are stored in sqlite_turso_types, not sqlite_schema
            _ => {}
        };

        Ok(())
    }

    /// Compute all resolved FKs *referencing* `table_name` (arg: `table_name` is the parent).
    /// Each item contains the child table, normalized columns/positions, and the parent lookup
    /// strategy (rowid vs. UNIQUE index or PK).
    ///
    /// The keys come in the order in which they apply to a row of the parent
    /// table, which the dialect chooses (see
    /// [crate::dialect::Dialect::foreign_key_order]). For SQLite, the keys of
    /// the table that was created last come first, and within a table the key
    /// that was declared last comes first. For PostgreSQL, the order is the
    /// reverse.
    pub fn resolved_fks_referencing(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Result<Vec<ResolvedFkRef>> {
        self.fks_referencing(
            namespace,
            table_name,
            |child_namespace, fk, child, parent| {
                self.resolve_fk(
                    child_namespace,
                    fk,
                    child,
                    parent,
                    /*require_unique=*/ false,
                )
                .map(Some)
            },
        )
    }

    /// The foreign keys that reference `table_name`, for the DELETE of its
    /// rows that DROP TABLE runs. Like SQLite, that DELETE ignores a key that
    /// has a mismatch, which is a key that does not resolve or whose parent
    /// key has no UNIQUE index. Other statements fail on such a key.
    pub(crate) fn resolved_fks_referencing_dropped_table(
        &self,
        namespace: NamespaceId,
        table_name: &str,
    ) -> Result<Vec<ResolvedFkRef>> {
        self.fks_referencing(
            namespace,
            table_name,
            |child_namespace, fk, child, parent| {
                match self.resolve_fk(
                    child_namespace,
                    fk,
                    child,
                    parent,
                    /*require_unique=*/ true,
                ) {
                    Ok(fk_ref) => Ok(Some(fk_ref)),
                    Err(LimboError::ForeignKeyConstraint(_)) => Ok(None),
                    Err(err) => Err(err),
                }
            },
        )
    }

    /// The foreign keys that `child_tbl` declares, for the DELETE of its rows
    /// that DROP TABLE runs. Like SQLite, that DELETE ignores a key that has a
    /// mismatch (for example, a parent without a matching UNIQUE index), while
    /// a key whose parent table does not exist returns `None` so its deferred
    /// violations can still be cancelled.
    pub(crate) fn resolved_fks_for_dropped_child(
        &self,
        namespace: NamespaceId,
        child_tbl: &Arc<BTreeTable>,
    ) -> Result<Vec<(Arc<ForeignKey>, Option<ResolvedFkRef>)>> {
        let mut out = Vec::try_with_capacity_ext(child_tbl.foreign_keys.len())?;

        for fk in &child_tbl.foreign_keys {
            match self.resolve_child_fk(namespace, fk, child_tbl) {
                Ok(resolved) => {
                    out.push_within_capacity((Arc::clone(fk), resolved))
                        .expect("dropped child FK vector was preallocated");
                }
                Err(LimboError::ForeignKeyConstraint(_)) => continue,
                Err(err) => return Err(err),
            }
        }

        Ok(out)
    }

    /// Collects what `resolve` returns for each foreign key whose parent is
    /// `table_name`. `resolve` gets the namespace of the child table, the
    /// key, the child table and the parent table, and returns `None` to leave
    /// the key out.
    fn fks_referencing(
        &self,
        namespace: NamespaceId,
        table_name: &str,
        mut resolve: impl FnMut(
            NamespaceId,
            &Arc<ForeignKey>,
            &Arc<BTreeTable>,
            &Arc<BTreeTable>,
        ) -> Result<Option<ResolvedFkRef>>,
    ) -> Result<Vec<ResolvedFkRef>> {
        let parent_tbl = self.get_btree_table(namespace, table_name).ok_or_else(|| {
            fk_mismatch_err("<unknown>", &normalize_ident(self.ident_rules, table_name))
        })?;

        // Most tables are not the parent of a foreign key, so the list makes
        // no room before its first key.
        let mut out = crate::alloc::vec![];
        for (child_namespace, objects) in &self.namespaces {
            for t in objects.tables.values() {
                let Some(child) = t.btree() else {
                    continue;
                };
                for fk in &child.foreign_keys {
                    if fk.parent_namespace != namespace
                        || !ident::same(self.ident_rules, &fk.parent_table, table_name)
                    {
                        continue;
                    }
                    if let Some(fk_ref) = resolve(*child_namespace, fk, &child, &parent_tbl)? {
                        out.try_push(fk_ref)?;
                    }
                }
            }
        }
        // The names order the tables that have no schema order.
        out.sort_by(|a: &ResolvedFkRef, b: &ResolvedFkRef| {
            let (first, second) = match self.foreign_key_order {
                ForeignKeyOrder::NewestFirst => (b, a),
                ForeignKeyOrder::OldestFirst => (a, b),
            };
            first
                .child_table
                .schema_order
                .cmp(&second.child_table.schema_order)
                .then_with(|| a.child_namespace.cmp(&b.child_namespace))
                .then_with(|| a.child_table.name.as_str().cmp(b.child_table.name.as_str()))
                .then_with(|| first.fk.decl_order.cmp(&second.fk.decl_order))
        });
        Ok(out)
    }

    /// Compute all resolved FKs *declared by* `child_table`.
    /// Unlike `resolved_fks_referencing`, this requires every non-rowid parent key
    /// to be backed by a non-partial UNIQUE index on exactly those columns.
    pub fn resolved_fks_for_child(
        &self,
        namespace: NamespaceId,
        child_table: &str,
        updated_cols: Option<&ColumnMask>,
    ) -> crate::Result<Vec<ResolvedFkRef>> {
        let child = self
            .get_btree_table(namespace, child_table)
            .ok_or_else(|| {
                fk_mismatch_err(&normalize_ident(self.ident_rules, child_table), "<unknown>")
            })?;

        let mut out = Vec::try_with_capacity_ext(child.foreign_keys.len())?;
        for fk in &child.foreign_keys {
            if let Some(updated_cols) = updated_cols {
                let is_self_ref = fk.parent_namespace == namespace
                    && ident::same(self.ident_rules, &child.name, &fk.parent_table);
                if !is_self_ref && !fk.child_key_assigned(&child, updated_cols) {
                    continue;
                }
            }

            let resolved = self
                .resolve_child_fk(namespace, fk, &child)?
                .ok_or_else(|| {
                    fk_mismatch_err(
                        &child.name.key(),
                        &normalize_ident(self.ident_rules, fk.parent_table.as_str()),
                    )
                })?;
            out.push_within_capacity(resolved)
                .expect("resolved FK vector was preallocated to child.foreign_keys.len()");
        }
        Ok(out)
    }

    /// Resolves `fk`, which `child` declares, as `resolved_fks_for_child`
    /// does. Returns `None` when no table, view or materialized view has the
    /// name of the parent table.
    pub fn resolve_child_fk(
        &self,
        namespace: NamespaceId,
        fk: &Arc<ForeignKey>,
        child: &Arc<BTreeTable>,
    ) -> crate::Result<Option<ResolvedFkRef>> {
        let parent_name = fk.parent_table.as_str();
        let Some(parent_tbl) = self.get_btree_table(fk.parent_namespace, parent_name) else {
            if self.get_table(fk.parent_namespace, parent_name).is_some()
                || self.get_view(fk.parent_namespace, parent_name).is_some()
                || self
                    .get_materialized_view(fk.parent_namespace, parent_name)
                    .is_some()
            {
                return Err(fk_mismatch_err(
                    &child.name.key(),
                    &normalize_ident(self.ident_rules, parent_name),
                ));
            }
            return Ok(None);
        };
        let resolved = self.resolve_fk(
            namespace,
            fk,
            child,
            &parent_tbl,
            /*require_unique=*/ true,
        )?;

        Ok(Some(resolved))
    }

    pub(crate) fn resolved_fks_for_check(
        &self,
        namespace: NamespaceId,
        child: &Arc<BTreeTable>,
    ) -> Result<Vec<FkCheckItem>> {
        let mut foreign_keys: Vec<&Arc<ForeignKey>> = child.foreign_keys.iter().try_collect()?;
        foreign_keys.sort_by_key(|fk| std::cmp::Reverse(fk.decl_order));

        let mut out = Vec::try_with_capacity_ext(foreign_keys.len())?;
        for (fkid, fk) in foreign_keys.into_iter().enumerate() {
            let Some(resolved) = self.resolve_child_fk(namespace, fk, child)? else {
                let mut child_pos = Vec::try_with_capacity_ext(fk.child_columns.len())?;
                for column_name in fk.child_columns.iter() {
                    let (pos, _) = child.get_column(column_name).ok_or_else(|| {
                        fk_mismatch_err(
                            &child.name.key(),
                            &normalize_ident(self.ident_rules, fk.parent_table.as_str()),
                        )
                    })?;
                    child_pos.try_push(pos)?;
                }
                out.try_push(FkCheckItem {
                    fkid,
                    parent_table: fk.parent_table.as_str().to_string(),
                    child_pos: child_pos.into_boxed_slice(),
                    parent: FkCheckParent::Missing,
                })?;
                continue;
            };

            let child_pos = resolved
                .columns
                .iter()
                .map(|c| c.child_pos)
                .try_collect::<Vec<_>>()?
                .into_boxed_slice();
            let parent = match resolved.parent_unique_index {
                Some(index) => FkCheckParent::Index {
                    parent_tbl: resolved.parent_table,
                    index,
                    columns: resolved.columns,
                },
                None => FkCheckParent::Rowid {
                    parent_tbl: resolved.parent_table,
                    columns: resolved.columns,
                },
            };
            out.try_push(FkCheckItem {
                fkid,
                parent_table: fk.parent_table.as_str().to_string(),
                child_pos,
                parent,
            })?;
        }
        Ok(out)
    }

    /// Resolve a single FK declared on `child` referencing `parent_tbl`.
    /// When `require_unique` is set, a non-rowid parent key must be backed by
    /// a non-partial UNIQUE index on exactly those columns.
    #[turso_macros::spec(
        ensures: |out| out.as_ref().map_or(true, |r| {
            !r.parent_cols.is_empty()
                && r.parent_cols.len() == fk.child_columns.len()
                && r.columns.len() == fk.child_columns.len()
                && (!r.parent_uses_rowid || r.parent_unique_index.is_none())
                && (r.parent_uses_rowid || !require_unique || r.parent_unique_index.is_some())
        }),
    )]
    fn resolve_fk(
        &self,
        child_namespace: NamespaceId,
        fk: &Arc<ForeignKey>,
        child: &Arc<BTreeTable>,
        parent_tbl: &Arc<BTreeTable>,
        require_unique: bool,
    ) -> Result<ResolvedFkRef> {
        let typer = self.typer();
        // child_columns is validated non-empty at parse time, but keep a defensive check
        // because schema can be loaded from user-provided sqlite files.
        if fk.child_columns.is_empty() {
            return Err(fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()));
        }

        let mut child_pos: Vec<usize> = Vec::try_with_capacity_ext(fk.child_columns.len())?;
        for cname in fk.child_columns.iter() {
            let (i, _) = child
                .get_column(cname)
                .ok_or_else(|| fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()))?;
            child_pos
                .push_within_capacity(i)
                .expect("child FK position vector was preallocated to fk.child_columns.len()");
        }

        // Resolve parent columns: explicit list, or default to parent's PK columns.
        let parent_cols: Box<[String]> = if fk.parent_columns.is_empty() {
            if parent_tbl.primary_key_columns.is_empty() {
                return Err(fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()));
            }
            parent_tbl
                .primary_key_columns
                .iter()
                .map(|(col, _)| col.clone())
                .try_collect()?
        } else {
            fk.parent_columns.clone()
        };

        if parent_cols.len() != fk.child_columns.len() {
            return Err(fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()));
        }

        let mut columns: Vec<ForeignKeyColumn> = Vec::try_with_capacity_ext(parent_cols.len())?;

        for (pc, &child_pos) in parent_cols.iter().zip(child_pos.iter()) {
            let Some((parent_pos, parent_column)) = parent_tbl.get_column(pc) else {
                return Err(fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()));
            };

            let child_column = &child.columns[child_pos];
            let parent_is_rowid = parent_column.is_rowid_alias();
            let column = match (child_column.value_type(), parent_column.value_type()) {
                // The typer decides the comparison. Typed columns have no affinity.
                (Some(_), Some(_)) => ForeignKeyColumn {
                    child_pos,
                    parent: ParentKeyColumn {
                        pos: parent_pos,
                        is_rowid: parent_is_rowid,
                        collation: if parent_is_rowid {
                            CollationSeq::BINARY
                        } else {
                            parent_column
                                .key_collation(typer, crate::dialect::KeyRequirement::Order)?
                        },
                    },
                    child_collation: None,
                    comparison_affinity: Affinity::Blob,
                    comparison: typed_key_column_comparison(
                        typer,
                        fk,
                        child,
                        child_column,
                        parent_column,
                    )?,
                },
                (None, None) => ForeignKeyColumn {
                    child_pos,
                    parent: ParentKeyColumn {
                        pos: parent_pos,
                        is_rowid: parent_is_rowid,
                        collation: if parent_is_rowid {
                            CollationSeq::BINARY
                        } else {
                            parent_column.collation()
                        },
                    },
                    child_collation: Some(child_column.collation()),
                    comparison_affinity: crate::translate::expr::do_comparison_affinity(
                        parent_column.affinity(),
                        child_column.affinity(),
                    ),
                    comparison: self.key_column_comparison(
                        child,
                        child_column,
                        parent_tbl,
                        parent_column,
                    ),
                },
                (Some(_), None) | (None, Some(_)) => {
                    unreachable!("a foreign key between a typed column and an untyped column")
                }
            };
            columns
                .push_within_capacity(column)
                .expect("FK column vector was preallocated to parent_cols.len()");
        }

        // A single-column parent key is the rowid when its column is the
        // INTEGER PRIMARY KEY alias. As in SQLite, a parent key names only real
        // columns, so a table's own rowid cannot be one.
        let parent_uses_rowid = columns.len() == 1 && columns[0].parent.is_rowid;

        let parent_unique_index = if parent_uses_rowid {
            None
        } else {
            let found = self
                .get_indices(fk.parent_namespace, parent_tbl.name.as_str())
                .find(|idx| self.index_enforces_parent_key(idx, &parent_cols, &columns))
                .cloned();
            if require_unique && found.is_none() {
                return Err(fk_mismatch_err(&child.name.key(), &parent_tbl.name.key()));
            }
            found
        };

        Ok(ResolvedFkRef {
            child_namespace,
            child_table: Arc::clone(child),
            parent_table: Arc::clone(parent_tbl),
            fk: Arc::clone(fk),
            parent_cols,
            columns: columns.into_boxed_slice(),
            parent_uses_rowid,
            parent_unique_index,
        })
    }

    /// Whether `index` can enforce a parent key with the columns
    /// `parent_cols`, compared as `columns` say: it is a UNIQUE index without
    /// a WHERE clause on exactly those columns, in that order, with their
    /// collations.
    pub fn index_enforces_parent_key(
        &self,
        index: &Index,
        parent_cols: &[String],
        columns: &[ForeignKeyColumn],
    ) -> bool {
        index.unique
            && index.where_clause.is_none()
            && index.columns.len() == parent_cols.len()
            && index
                .columns
                .iter()
                .zip(parent_cols.iter())
                .zip(columns.iter())
                .all(|((ic, pc), column)| {
                    ident::same(self.ident_rules, &ic.name, pc)
                        && ic.collation == column.parent.collation
                })
    }

    /// Returns true if `table_name` is the parent or the child of any FOREIGN KEY.
    pub(crate) fn has_foreign_keys(&self, namespace: NamespaceId, table_name: &str) -> bool {
        // Check has_child_fks first: it is one lookup, and
        // any_resolved_fks_referencing can scan every table.
        self.has_child_fks(namespace, table_name)
            || self.any_resolved_fks_referencing(namespace, table_name)
    }

    /// Returns if any table declares a FOREIGN KEY whose parent is `table_name`.
    pub fn any_resolved_fks_referencing(&self, namespace: NamespaceId, table_name: &str) -> bool {
        self.namespaces.values().any(|objects| {
            objects.tables.values().any(|t| {
                let Some(bt) = t.btree() else {
                    return false;
                };
                bt.foreign_keys.iter().any(|fk| {
                    fk.parent_namespace == namespace
                        && ident::same(self.ident_rules, &fk.parent_table, table_name)
                })
            })
        })
    }

    /// Returns true if `table_name` declares any FOREIGN KEYs
    pub(crate) fn has_child_fks(&self, namespace: NamespaceId, table_name: &str) -> bool {
        self.get_table(namespace, table_name)
            .and_then(|t| t.btree())
            .is_some_and(|t| !t.foreign_keys.is_empty())
    }

    fn check_object_name_conflict(
        &self,
        namespace: NamespaceId,
        name: &str,
        creating: SchemaObjectType,
    ) -> Result<()> {
        if let Some(existing) = self.get_object_type(namespace, name) {
            // Match SQLite's message shapes: indexes and tables/views live in
            // different namespaces, so a cross-namespace clash names the other
            // side ("there is already a ...") instead of "already exists".
            return Err(match (creating, existing) {
                (SchemaObjectType::Index, SchemaObjectType::Index) => {
                    LimboError::DuplicateTable(format!("index {name} already exists"))
                }
                (SchemaObjectType::Index, _) => {
                    LimboError::ParseError(format!("there is already a table named {name}"))
                }
                (_, SchemaObjectType::Index) => {
                    LimboError::ParseError(format!("there is already an index named {name}"))
                }
                (_, SchemaObjectType::Table) => {
                    LimboError::DuplicateTable(format!("table {name} already exists"))
                }
                (_, SchemaObjectType::View) => {
                    LimboError::DuplicateTable(format!("view {name} already exists"))
                }
            });
        }
        Ok(())
    }

    pub fn get_sequence(&self, namespace: NamespaceId, name: &str) -> Option<&Arc<Sequence>> {
        self.namespace(namespace)
            .sequences
            .get(&normalize_ident(self.ident_rules, name))
    }

    /// Whether namespace `namespace` has the sequence `name`. Unlike
    /// [`Self::get_sequence`], the namespace need not exist: the backing
    /// table of a sequence is in the root namespace, so a loader can meet it
    /// before anything has added the sequence's namespace.
    pub(crate) fn has_sequence(&self, namespace: NamespaceId, name: &str) -> bool {
        self.namespaces.get(&namespace).is_some_and(|objects| {
            objects
                .sequences
                .contains_key(&normalize_ident(self.ident_rules, name))
        })
    }

    /// Remove a sequence and its backing table from the in-memory schema.
    pub(crate) fn remove_sequence(&mut self, namespace: NamespaceId, name: &str) {
        let normalized = normalize_ident(self.ident_rules, name);
        self.namespace_mut(namespace).sequences.remove(&normalized);
        let backing_table = crate::translate::sequence::sequence_backing_table_name(&mangle_name(
            namespace,
            &normalized,
        ));
        self.namespace_mut(NamespaceId::ROOT)
            .tables
            .remove(backing_table.as_str());
    }

    /// Returns the type of schema object with the given name, if one exists.
    /// Checks tables, views, and indexes.
    pub fn get_object_type(&self, namespace: NamespaceId, name: &str) -> Option<SchemaObjectType> {
        let normalized_name = self.normalize_table_lookup_name(name);
        let objects = self.namespace(namespace);

        if objects.tables.contains_key(&*normalized_name) {
            return Some(SchemaObjectType::Table);
        }

        if objects.views.contains_key(&*normalized_name) {
            return Some(SchemaObjectType::View);
        }

        if objects
            .view_maps()
            .incompatible_materialized_view_roots
            .contains_key(&*normalized_name)
        {
            return Some(SchemaObjectType::View);
        }

        if objects.indexes.by_name(self.ident_rules, name).is_some() {
            return Some(SchemaObjectType::Index);
        }

        None
    }

    /// The objects of namespace `id`. The namespace must exist: the root
    /// always does, and any other id comes from this schema.
    fn namespace(&self, id: NamespaceId) -> &NamespaceSchema {
        self.namespaces
            .get(&id)
            .expect("the schema has the namespace whose objects are read")
    }

    /// The objects of namespace `id`, to change. The namespace must exist:
    /// the root always does, and any other id comes from this schema.
    fn namespace_mut(&mut self, id: NamespaceId) -> &mut NamespaceSchema {
        self.namespaces
            .get_mut(&id)
            .expect("the schema has the namespace whose objects are changed")
    }
}

/// Orders `nodes` so that each node comes before the nodes that
/// `dependents_of` returns for it. Among the nodes that can come next, the
/// smallest comes first, so the order does not depend on the order of a hash
/// set. A dependent that is not in `nodes` is ignored. None when the
/// dependencies have a cycle.
fn dependency_order<I>(
    nodes: &HashSet<String>,
    dependents_of: impl Fn(&str) -> I,
) -> Result<Option<Vec<String>>, TryReserveError>
where
    I: IntoIterator<Item = String>,
{
    let mut indegree = nodes
        .iter()
        .map(|node| (node.clone(), 0usize))
        .collect::<HashMap<_, _>>();
    for node in nodes {
        for dependent in dependents_of(node) {
            if let Some(degree) = indegree.get_mut(&dependent) {
                *degree += 1;
            }
        }
    }
    let mut ready = indegree
        .iter()
        .filter_map(|(node, degree)| (*degree == 0).then_some(node.clone()))
        .collect::<std::collections::BTreeSet<_>>();
    let mut order = Vec::try_with_capacity_ext(nodes.len())?;
    while let Some(node) = ready.pop_first() {
        for dependent in dependents_of(&node) {
            let Some(degree) = indegree.get_mut(&dependent) else {
                continue;
            };
            *degree -= 1;
            if *degree == 0 {
                ready.insert(dependent);
            }
        }
        order.push(node);
    }
    Ok((order.len() == nodes.len()).then_some(order))
}

/// Type and domain names are stored as written, so `"my domain"` keeps its
/// quotes, while a column's declared type is dequoted like SQLite does.
pub(crate) fn type_registry_key(type_name: &str) -> String {
    crate::util::dequote(type_name).to_lowercase()
}

impl TryClone for UniqueSet {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            columns: self.columns.try_clone()?,
            is_primary_key: self.is_primary_key,
            placement: self.placement,
            conflict_clause: self.conflict_clause,
            constraint_name: self.constraint_name.clone(),
        })
    }
}

// Copy enums stored as `Vec` elements: their clone cannot allocate.
crate::alloc::impl_try_clone_via_clone!(
    crate::ast::SortOrder,
    crate::translate::collate::CollationSeq,
);

// Std-pinned schema element types: every owned field allocates through the
// std global allocator (Strings, `std::vec::Vec`, boxed parser AST), so
// forwarding to `Clone` is correct today. TODO(alloc): give these real
// fallible impls when their fields become allocator-aware.
crate::alloc::impl_try_clone_via_clone!(Column, IndexColumn, CheckConstraint, UniqueSetColumn);

impl Schema {
    #[turso_macros::allocation_site(crate::alloc::SchemaAllocationSite::MakeMut)]
    pub(crate) fn try_make_mut(schema: &mut Arc<Self>) -> Result<&mut Self, TryReserveError> {
        if Arc::get_mut(schema).is_none() {
            *schema = Arc::new(schema.as_ref().try_clone()?);
        }
        Ok(Arc::get_mut(schema).expect("schema was made unique above"))
    }
}

impl TryClone for View {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            name: self.name.clone(),
            sql: self.sql.clone(),
            select_stmt: self.select_stmt.clone(),
            columns: self.columns.try_clone()?,
            explicit_columns: self.explicit_columns.try_clone()?,
        })
    }
}

impl TryClone for VirtualTable {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            name: self.name.clone(),
            columns: self.columns.try_clone()?,
            strict: self.strict,
            kind: self.kind,
            vtab_type: self.vtab_type.clone(),
            vtab_id: self.vtab_id,
            is_droppable: self.is_droppable,
            innocuous: self.innocuous,
            ident_rules: self.ident_rules,
        })
    }
}

impl TryClone for BTreeTable {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            root_page: self.root_page,
            name: self.name.clone(),
            primary_key_columns: self.primary_key_columns.try_clone()?,
            primary_key_placement: self.primary_key_placement,
            columns: self.columns.try_clone()?,
            has_rowid: self.has_rowid,
            is_strict: self.is_strict,
            has_autoincrement: self.has_autoincrement,
            unique_sets: self.unique_sets.try_clone()?,
            foreign_keys: self.foreign_keys.try_clone()?,
            check_constraints: self.check_constraints.try_clone()?,
            rowid_alias_conflict_clause: self.rowid_alias_conflict_clause,
            primary_key_constraint_name: self.primary_key_constraint_name.clone(),
            has_virtual_columns: self.has_virtual_columns,
            has_generated_columns: self.has_generated_columns,
            logical_to_physical_map: self.logical_to_physical_map.try_clone()?,
            schema_order: self.schema_order,
            column_dependencies: Default::default(),
        })
    }
}

impl TryClone for FromClauseSubquery {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            name: self.name.clone(),
            plan: self.plan.clone(),
            columns: self.columns.try_clone()?,
            column_types: self.column_types.clone(),
            dialect_column_types: self.dialect_column_types.clone(),
            renamed_columns: self.renamed_columns.clone(),
            parenthesized_join_columns: self.parenthesized_join_columns.clone(),
            result_columns_start_reg: self.result_columns_start_reg,
            materialized_cursor_id: self.materialized_cursor_id,
            cte: self.cte,
            rules: self.rules,
        })
    }
}

impl TryClone for RecursiveCteInput {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            name: self.name.clone(),
            columns: self.columns.try_clone()?,
            column_types: self.column_types.clone(),
            renamed_columns: self.renamed_columns.clone(),
            rules: self.rules,
        })
    }
}

impl TryClone for Table {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(match self {
            Table::BTree(table) => Table::BTree(Arc::new(table.as_ref().try_clone()?)),
            Table::Virtual(table) => Table::Virtual(Arc::new(table.as_ref().try_clone()?)),
            Table::FromClauseSubquery(from_clause_subquery) => {
                Table::FromClauseSubquery(Arc::new(from_clause_subquery.as_ref().try_clone()?))
            }
            Table::RecursiveCteInput(input) => {
                Table::RecursiveCteInput(Arc::new(input.as_ref().try_clone()?))
            }
        })
    }
}

impl TryClone for Index {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            name: self.name.clone(),
            table_name: self.table_name.clone(),
            root_page: self.root_page,
            columns: self.columns.try_clone()?,
            unique: self.unique,
            ephemeral: self.ephemeral,
            has_rowid: self.has_rowid,
            where_clause: self.where_clause.clone(),
            prefilter: self.prefilter.clone(),
            index_method: self.index_method.clone(),
            on_conflict: self.on_conflict,
            constraint_name: self.constraint_name.clone(),
            bound: self.bound.clone(),
        })
    }
}

impl TryClone for Schema {
    /// The copy shares the tables, indexes, views and triggers with `self`,
    /// because they are behind an `Arc`. Code that changes one of them in a
    /// schema must copy it first with `Arc::make_mut`, so the change does not
    /// reach the other schemas.
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        let namespaces = self
            .namespaces
            .iter()
            .map(|(id, objects)| {
                let objects =
                    <Box<NamespaceSchema> as TursoTryNewExt<_>>::try_new(objects.try_clone()?)
                        .map_err(|_| TryReserveError)?;
                Ok::<_, TryReserveError>((*id, objects))
            })
            .try_collect::<Result<_, TryReserveError>>()??;
        Ok(Self {
            namespaces,
            #[cfg(feature = "conn_raw_api")]
            table_names_by_root_page: self.table_names_by_root_page.try_clone()?,
            schema_version: self.schema_version,
            analyze_stats: self.analyze_stats.clone(),
            supports_namespaces: self.supports_namespaces,
            default_namespaces: self.default_namespaces,
            ident_rules: self.ident_rules,
            namespace_names_loaded: self.namespace_names_loaded,
            last_table_schema_order: self.last_table_schema_order,
            foreign_key_order: self.foreign_key_order,
            foreign_key_comparison_lookup: self.foreign_key_comparison_lookup,
            dialect: self.dialect.clone(),
            pending_views: self.pending_views.clone(),
            dialect_schema: self.dialect_schema.clone(),
            dropped_root_pages: self.dropped_root_pages.try_clone()?,
            type_registry: self.type_registry.try_clone()?,
            custom_types_enabled: self.custom_types_enabled,
            enum_ranks: Arc::clone(&self.enum_ranks),
        })
    }
}

impl TryClone for NamespaceSchema {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        let tables = self
            .tables
            .iter()
            .map(|(name, table)| (name.clone(), Arc::clone(table)))
            .try_collect()?;
        let indexes = self.indexes.try_clone()?;
        let view_maps = match self.view_maps.as_deref() {
            Some(maps) => Some(
                <Box<ViewMaps> as TursoTryNewExt<_>>::try_new(maps.try_clone()?)
                    .map_err(|_| TryReserveError)?,
            ),
            None => None,
        };
        let views = self
            .views
            .iter()
            .map(|(name, view)| (name.clone(), Arc::clone(view)))
            .try_collect()?;
        let view_order = self.view_order.iter().cloned().try_collect()?;
        let triggers = self
            .triggers
            .iter()
            .map(|(table_name, triggers)| {
                Ok::<_, TryReserveError>((
                    table_name.clone(),
                    triggers.iter().map(Arc::clone).try_collect()?,
                ))
            })
            .try_collect::<Result<_, TryReserveError>>()??;
        Ok(Self {
            name: self.name.clone(),
            tables,
            views,
            view_order,
            triggers,
            indexes,
            view_maps,
            sequences: self.sequences.try_clone()?,
        })
    }
}

impl NamespaceSchema {
    /// The view maps, or [NO_VIEW_MAPS] if the namespace has none, for a
    /// read.
    fn view_maps(&self) -> &ViewMaps {
        self.view_maps.as_deref().unwrap_or(&NO_VIEW_MAPS)
    }

    /// The view maps, made if the namespace has none, for an insert.
    fn view_maps_mut(&mut self) -> &mut ViewMaps {
        self.view_maps.get_or_insert_with(Box::default)
    }
}

impl TryClone for ViewMaps {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        let incremental_views = self
            .incremental_views
            .iter()
            .map(|(name, view)| (name.clone(), view.clone()))
            .try_collect()?;
        Ok(Self {
            incremental_views,
            table_to_materialized_views: self.table_to_materialized_views.try_clone()?,
            incompatible_views: self.incompatible_views.try_clone()?,
            incompatible_materialized_view_roots: self
                .incompatible_materialized_view_roots
                .try_clone()?,
            broken_views: self.broken_views.try_clone()?,
        })
    }
}

/// Maps schema column indices to register offsets for DML operations.
//TODO this should be integrated into a Columns domain type
// This type should also replace BTreeTable::has_virtual_columns
#[derive(Debug, Clone)]
pub enum ColumnLayout {
    Identity {
        column_count: usize,
    },
    Mapped {
        // col_index -> offset
        offsets: Vec<usize>,
        non_virtual_col_count: usize,
    },
}

impl ColumnLayout {
    pub(crate) fn from_table(table: &Table) -> Result<Self, TryReserveError> {
        match table {
            Table::BTree(btree) => Self::from_btree(btree),
            Table::Virtual(vtable) => Ok(Self::Identity {
                column_count: vtable.as_ref().columns.len(),
            }),
            Table::FromClauseSubquery(subquery) => Ok(Self::Identity {
                column_count: subquery.columns.len(),
            }),
            Table::RecursiveCteInput(input) => Ok(Self::Identity {
                column_count: input.columns.len(),
            }),
        }
    }

    pub(crate) fn from_btree(btree: &BTreeTable) -> Result<Self, TryReserveError> {
        // Most tables have the identity layout, which does not keep the map.
        // Thus check for it before the copy of the map, because each DML
        // statement gets the layout of its table more than once.
        if Self::is_identity(&btree.columns, &btree.logical_to_physical_map) {
            return Ok(Self::Identity {
                column_count: btree.columns.len(),
            });
        }
        Self::from_offsets(&btree.columns, btree.logical_to_physical_map.try_clone()?)
    }

    /// The layout of `columns` stored in the order of a rowid table.
    pub(crate) fn from_columns(
        rules: &dyn IdentRules,
        columns: &[Column],
    ) -> Result<Self, TryReserveError> {
        let offsets = BTreeTable::try_build_logical_to_physical_map(rules, columns, &[], true)?;
        Self::from_offsets(columns, offsets)
    }

    /// The layout of `columns` when column `i` is at record offset `offsets[i]`.
    fn from_offsets(columns: &[Column], offsets: Vec<usize>) -> Result<Self, TryReserveError> {
        if Self::is_identity(columns, &offsets) {
            Ok(Self::Identity {
                column_count: columns.len(),
            })
        } else {
            let non_virtual_col_count =
                columns.iter().filter(|c| !c.is_virtual_generated()).count();
            Ok(Self::Mapped {
                offsets,
                non_virtual_col_count,
            })
        }
    }

    /// Whether no column of `columns` is a virtual generated column and
    /// column `i` is at record offset `offsets[i]` for each `i`.
    fn is_identity(columns: &[Column], offsets: &[usize]) -> bool {
        columns.iter().all(|c| !c.is_virtual_generated())
            && offsets.iter().copied().eq(0..columns.len())
    }

    /// Map a schema column index to its register offset.
    #[inline(always)]
    pub(crate) fn to_reg_offset(&self, col_idx: usize) -> usize {
        match self {
            Self::Identity { .. } => col_idx,
            Self::Mapped { offsets, .. } => offsets[col_idx],
        }
    }

    /// Resolve schema column index to an absolute register.
    #[inline(always)]
    pub(crate) fn to_register(&self, base: usize, schema_idx: usize) -> usize {
        base + self.to_reg_offset(schema_idx)
    }

    /// The register that holds `column`, the column at `schema_idx`, of a row
    /// whose columns start at `base` and whose rowid is in `rowid_reg`. The
    /// column register of a rowid alias holds NULL, so the value of a rowid
    /// alias is in `rowid_reg`.
    #[inline(always)]
    pub(crate) fn column_register(
        &self,
        base: usize,
        rowid_reg: usize,
        schema_idx: usize,
        column: &Column,
    ) -> usize {
        if column.is_rowid_alias() {
            rowid_reg
        } else {
            self.to_register(base, schema_idx)
        }
    }

    /// Each column of `columns` with the register that holds it, as
    /// [Self::column_register] gives it.
    pub(crate) fn row_registers<'a>(
        &'a self,
        columns: &'a [Column],
        base: usize,
        rowid_reg: usize,
    ) -> impl Iterator<Item = (&'a Column, usize)> + 'a {
        columns
            .iter()
            .enumerate()
            .map(move |(idx, column)| (column, self.column_register(base, rowid_reg, idx, column)))
    }

    #[inline(always)]
    pub(crate) fn num_non_virtual_cols(&self) -> usize {
        match self {
            Self::Identity {
                column_count: total,
            } => *total,
            Self::Mapped {
                non_virtual_col_count,
                ..
            } => *non_virtual_col_count,
        }
    }

    #[inline(always)]
    pub fn column_count(&self) -> usize {
        match self {
            Self::Identity {
                column_count: total,
            } => *total,
            Self::Mapped { offsets, .. } => offsets.len(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Table {
    BTree(Arc<BTreeTable>),
    Virtual(Arc<VirtualTable>),
    FromClauseSubquery(Arc<FromClauseSubquery>),
    RecursiveCteInput(Arc<RecursiveCteInput>),
}

impl Table {
    pub(crate) fn get_root_page(&self) -> crate::Result<i64> {
        match self {
            Table::BTree(table) => Ok(table.root_page),
            Table::Virtual(_) => Err(crate::LimboError::InternalError(
                "Virtual tables do not have a root page".to_string(),
            )),
            Table::FromClauseSubquery(_) => Err(crate::LimboError::InternalError(
                "FROM clause subqueries do not have a root page".to_string(),
            )),
            Table::RecursiveCteInput(_) => Err(crate::LimboError::InternalError(
                "recursive CTE inputs do not have a root page".to_string(),
            )),
        }
    }

    /// The rules that say when two names are the same name in this table.
    pub(crate) fn ident_rules(&self) -> &'static dyn IdentRules {
        match self {
            Self::BTree(table) => table.name.rules(),
            Self::FromClauseSubquery(subquery) => subquery.rules,
            Self::RecursiveCteInput(input) => input.rules,
            Self::Virtual(table) => table.ident_rules,
        }
    }

    /// The name of the table. For a B-tree table, it is the name as the
    /// statement that made the table wrote it.
    pub fn name(&self) -> &str {
        match self {
            Self::BTree(table) => table.name.as_str(),
            Self::Virtual(table) => &table.name,
            Self::FromClauseSubquery(from_clause_subquery) => &from_clause_subquery.name,
            Self::RecursiveCteInput(input) => &input.name,
        }
    }

    /// The name that code used before a B-tree table kept its name as
    /// written: for a B-tree table, a lowercase copy of the name, and for
    /// another table, a copy of the name.
    ///
    /// Messages and instructions still have this name. Each call
    /// allocates, so do not add one: use `name`.
    pub fn legacy_name(&self) -> String {
        self.legacy_name_ref().into_owned()
    }

    /// [`Self::legacy_name`], without a copy when the name already has that
    /// form.
    pub(crate) fn legacy_name_ref(&self) -> Cow<'_, str> {
        match self {
            Self::BTree(table) => table.name.rules().key(table.name.as_str()),
            Self::Virtual(_) | Self::FromClauseSubquery(_) | Self::RecursiveCteInput(_) => {
                Cow::Borrowed(self.name())
            }
        }
    }

    pub(crate) fn get_column_at(&self, index: usize) -> Option<&Column> {
        match self {
            Self::BTree(table) => table.columns.get(index),
            Self::Virtual(table) => table.columns.get(index),
            Self::FromClauseSubquery(from_clause_subquery) => {
                from_clause_subquery.columns.get(index)
            }
            Self::RecursiveCteInput(input) => input.columns.get(index),
        }
    }

    /// Returns the column position and column for a given column name.
    pub(crate) fn get_column_by_name(&self, name: &str) -> Option<(usize, &Column)> {
        match self {
            Self::BTree(table) => table.get_column(name),
            Self::Virtual(table) => {
                table.columns.iter().enumerate().find(|(_, col)| {
                    crate::schema::ident::same(self.ident_rules(), &col.name, name)
                })
            }
            Self::FromClauseSubquery(from_clause_subquery) => from_clause_subquery
                .columns
                .iter()
                .enumerate()
                .find(|(_, col)| crate::schema::ident::same(self.ident_rules(), &col.name, name)),
            Self::RecursiveCteInput(input) => {
                input.columns.iter().enumerate().find(|(_, col)| {
                    crate::schema::ident::same(self.ident_rules(), &col.name, name)
                })
            }
        }
    }

    /// The name that the query gave column `index`. It differs from the name
    /// of the column when the column is one of two columns of a subquery with
    /// the same name: the later one is renamed, to `a:1` for `a`.
    pub(crate) fn column_name_in_query(&self, index: usize) -> &str {
        let renamed_columns = match self {
            Self::FromClauseSubquery(subquery) => subquery.renamed_columns.as_slice(),
            Self::RecursiveCteInput(input) => input.renamed_columns.as_slice(),
            Self::BTree(_) | Self::Virtual(_) => &[],
        };
        renamed_columns
            .iter()
            .find(|renamed| renamed.index == index)
            .map_or_else(
                || self.columns()[index].name.as_str(),
                |renamed| renamed.name_in_query.as_str(),
            )
    }

    pub(crate) fn parenthesized_join_columns(&self) -> Option<&[ParenthesizedJoinColumn]> {
        match self {
            Self::FromClauseSubquery(subquery) => subquery.parenthesized_join_columns.as_deref(),
            _ => None,
        }
    }

    pub fn columns(&self) -> &[Column] {
        match self {
            Self::BTree(table) => &table.columns,
            Self::Virtual(table) => &table.columns,
            Self::FromClauseSubquery(from_clause_subquery) => &from_clause_subquery.columns,
            Self::RecursiveCteInput(input) => &input.columns,
        }
    }

    pub fn is_strict(&self) -> bool {
        match self {
            Self::BTree(table) => table.is_strict,
            Self::Virtual(table) => table.strict,
            Self::FromClauseSubquery(_) => false,
            Self::RecursiveCteInput(_) => false,
        }
    }

    pub fn btree(&self) -> Option<Arc<BTreeTable>> {
        match self {
            Self::BTree(table) => Some(table.clone()),
            Self::Virtual(_) => None,
            Self::FromClauseSubquery(_) => None,
            Self::RecursiveCteInput(_) => None,
        }
    }

    /// Like `btree()` but returns an error instead of None.
    pub(crate) fn require_btree(&self) -> crate::Result<Arc<BTreeTable>> {
        self.btree().ok_or_else(|| {
            crate::LimboError::InternalError(
                "operation requires a btree table, not a virtual table".into(),
            )
        })
    }

    pub(crate) fn btree_mut(&mut self) -> Option<&mut Arc<BTreeTable>> {
        match self {
            Self::BTree(table) => Some(table),
            Self::Virtual(_) => None,
            Self::FromClauseSubquery(_) => None,
            Self::RecursiveCteInput(_) => None,
        }
    }

    pub(crate) fn virtual_table(&self) -> Option<Arc<VirtualTable>> {
        match self {
            Self::Virtual(table) => Some(table.clone()),
            _ => None,
        }
    }
}

impl PartialEq for Table {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::BTree(a), Self::BTree(b)) => Arc::ptr_eq(a, b),
            (Self::Virtual(a), Self::Virtual(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// Where a constraint of a table is declared. SQL has two places for one: in
/// a column definition, as in `a INT UNIQUE`, or after the column definitions,
/// as in `UNIQUE (a, b)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ConstraintPlacement {
    /// A column constraint, in the definition of its column.
    Column,
    /// A table constraint, after the column definitions.
    Table,
}

/// UniqueSet describes a column or set of columns for which rows are unique (PRIMARY KEY, UNIQUE)
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UniqueSet {
    pub columns: Vec<UniqueSetColumn>,
    pub is_primary_key: bool,
    pub placement: ConstraintPlacement,
    pub(crate) conflict_clause: Option<ResolveType>,
    /// Explicit constraint name from `CONSTRAINT name UNIQUE/PRIMARY KEY`, if given.
    pub constraint_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UniqueSetColumn {
    pub name: String,
    pub sort_order: SortOrder,
    pub collation: Option<TextCollation>,
    pub nulls_order: Option<NullsOrder>,
}

#[derive(Clone, Debug)]
pub struct CheckConstraint {
    /// Optional constraint name
    pub name: Option<String>,
    /// The CHECK expression as written. `bound` has it bound.
    pub expr: ast::Expr,
    /// The expression's source text exactly as the user wrote it between the
    /// CHECK parens (whitespace-trimmed). SQLite reports an unnamed failed
    /// constraint with this text, not a re-rendering of the expression.
    pub source: Option<String>,
    /// Column name if this is a column-level CHECK constraint (defined inline with the column).
    /// None if this is a table-level CHECK constraint.
    pub column: Option<String>,
    /// The stored name of the domain that the constraint comes from, when
    /// the schema copied it from the type of `column`. None for a constraint
    /// that the definition of the table has.
    pub domain: Option<String>,
    /// `expr` bound.
    pub(crate) bound: Bound<ast::Expr>,
}

/// A schema expression, or the expressions of an index, bound once to
/// [ast::TableInternalId::SELF_TABLE] by [Schema::bind_schema_expressions] or by the
/// statement that creates it. None until then. An expression that does not
/// bind fails the bind pass, as SQLite does not load such a schema.
pub type Bound<T> = Option<T>;

/// The value of `bound`. Each schema expression that a statement can see is
/// bound.
fn bound<T>(bound: &Bound<T>) -> &T {
    let bound = bound.as_ref();
    turso_assert!(bound.is_some(), "schema expression is not bound");
    bound.expect("asserted above")
}

impl CheckConstraint {
    pub fn new(
        name: Option<&ast::Name>,
        expr: &ast::Expr,
        source: Option<&str>,
        column: Option<&str>,
    ) -> Self {
        Self {
            name: name.map(|n| n.as_str().to_string()),
            expr: expr.clone(),
            source: source.map(|s| s.to_string()),
            column: column.map(|s| s.to_string()),
            domain: None,
            bound: None,
        }
    }

    /// The bound expression. A statement that evaluates the constraint uses
    /// it. Each CHECK constraint that a statement can see is bound.
    pub(crate) fn bound_expr(&self) -> &ast::Expr {
        bound(&self.bound)
    }

    /// Returns the SQL representation of this CHECK constraint (e.g. `CHECK(x > 0)`).
    pub fn sql(&self) -> String {
        match &self.source {
            // Keep the user's spelling when rebuilding SQL. Put the closing
            // paren on a new line when a line comment might otherwise swallow
            // it. Closed block comments are safe as-is.
            Some(source) if !source.is_empty() => {
                let newline = if source.contains("--") { "\n" } else { "" };
                format!("CHECK({source}{newline})")
            }
            _ => format!("CHECK({})", self.expr),
        }
    }
}

/// RAII wrapper that resets its inner value when cloned.
#[derive(Debug, Default)]
struct ResetOnClone<T: Default>(T);

impl<T: Default> Clone for ResetOnClone<T> {
    fn clone(&self) -> Self {
        Self(T::default())
    }
}

bitflags! {
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct BTreeCharacteristics: u8 {
        /// Table has a rowid column (i.e. not `WITHOUT ROWID`).
        const HAS_ROWID         = 0b0000_0001;
        /// Table is declared `STRICT`.
        const STRICT            = 0b0000_0010;
        /// Table has an `AUTOINCREMENT` column.
        const HAS_AUTOINCREMENT = 0b0000_0100;
    }
}

#[derive(Debug)]
struct GeneratedColGraph {
    /// `dependencies[j]` = columns `j` transitively reads from (excludes `j`).
    dependencies: Vec<ColumnMask>,
    /// `dependents[i]` = columns that transitively read from `i` (excludes `i`).
    dependents: Vec<ColumnMask>,
    /// All column indices, built by passes over the table in column order, each
    /// pass taking every column whose inputs are already taken.
    topological_sort: Vec<usize>,
}

impl GeneratedColGraph {
    fn build(rules: &dyn IdentRules, columns: &[Column]) -> Result<Self> {
        let n = columns.len();

        let mut direct_deps = try_vec![ColumnMask::default(); n]?;
        let mut direct_dependents = try_vec![ColumnMask::default(); n]?;
        let mut in_degree: Vec<u32> = try_vec![0; n]?;

        // walk each generated column's expression once to extract edges
        for (j, col) in columns.iter().enumerate() {
            let (GeneratedType::Virtual { ref expr, .. } | GeneratedType::Stored { ref expr, .. }) =
                col.generated_type()
            else {
                continue;
            };
            let mut direct = BitSet::default();
            collect_column_dependencies_of_gencol(rules, expr, columns, &mut direct);
            if direct.get(j) {
                bail_parse_error!(
                    "generated column \"{}\" cannot reference itself",
                    col.name.as_str()
                );
            }
            let direct_mask: ColumnMask = ColumnMask::try_from_iter(direct.iter())?;
            direct_deps[j].union_with(&direct_mask)?;
            for i in direct.iter() {
                direct_dependents[i].set(j)?;
                in_degree[j] += 1;
            }
        }

        let mut topological_sort: Vec<usize> = Vec::try_with_capacity_ext(n)?;
        let mut sorted = try_vec![false; n]?;
        loop {
            let sorted_before_pass = topological_sort.len();
            for i in 0..n {
                if sorted[i] || in_degree[i] > 0 {
                    continue;
                }
                sorted[i] = true;
                topological_sort.try_push(i)?;
                for j in direct_dependents[i].iter() {
                    in_degree[j] -= 1;
                }
            }
            if topological_sort.len() == sorted_before_pass {
                break;
            }
        }

        // see if there's cycles in the graph
        if topological_sort.len() != n {
            let cycle_names: Vec<&str> = (0..n)
                .filter(|i| in_degree[*i] > 0)
                .map(|i| columns[i].name.as_str())
                .try_collect()?;
            bail_parse_error!(
                "circular dependency in generated columns: {}",
                cycle_names.join(", ")
            );
        }

        // compute transitive closures.
        let mut dependencies = try_vec![ColumnMask::default(); n]?;
        for &j in &topological_sort {
            dependencies[j] = direct_deps[j].try_clone()?;
            for i in direct_deps[j].iter() {
                let snapshot = dependencies[i].try_clone()?;
                dependencies[j].union_with(&snapshot)?;
            }
        }

        // compute transitive closures of the transpose graph (dependents)
        let mut dependents = try_vec![ColumnMask::default(); n]?;
        for &i in topological_sort.iter().rev() {
            dependents[i] = direct_dependents[i].try_clone()?;
            for j in direct_dependents[i].iter() {
                let snapshot = dependents[j].try_clone()?;
                dependents[i].union_with(&snapshot)?;
            }
        }

        Ok(Self {
            dependencies,
            dependents,
            topological_sort,
        })
    }
}

#[derive(Clone, Debug)]
pub struct BTreeTable {
    pub root_page: i64,
    pub name: Ident,
    pub primary_key_columns: Vec<(String, SortOrder)>,
    /// Where the PRIMARY KEY is declared. None when the table has no PRIMARY KEY.
    pub(crate) primary_key_placement: Option<ConstraintPlacement>,
    columns: Vec<Column>,
    pub has_rowid: bool,
    pub is_strict: bool,
    pub has_autoincrement: bool,
    pub unique_sets: Vec<UniqueSet>,
    pub foreign_keys: Vec<Arc<ForeignKey>>,
    pub check_constraints: Vec<CheckConstraint>,
    /// ON CONFLICT clause for the INTEGER PRIMARY KEY constraint.
    /// Stored here because rowid-alias PKs have their UniqueSet removed.
    pub(crate) rowid_alias_conflict_clause: Option<ResolveType>,
    pub primary_key_constraint_name: Option<String>,
    pub has_virtual_columns: bool,
    /// True when a column of the table is generated, VIRTUAL or STORED. It is
    /// kept with `has_virtual_columns`, so that a walk over all the tables of a
    /// schema can skip a table without reading its columns.
    has_generated_columns: bool,
    pub(crate) logical_to_physical_map: Vec<usize>,
    /// The place of the table among the tables of its database, in the order
    /// of their rows in `sqlite_schema`, which is the order in which the
    /// tables were created. It orders the foreign keys that reference a
    /// table (see [Schema::resolved_fks_referencing]). `None` for a table that
    /// has no row in `sqlite_schema`.
    schema_order: Option<NonZeroU64>,
    column_dependencies: ResetOnClone<OnceLock<GeneratedColGraph>>,
}

pub(crate) struct ColumnsMut<'a> {
    table: &'a mut BTreeTable,
}

impl std::ops::Deref for ColumnsMut<'_> {
    type Target = Vec<Column>;
    fn deref(&self) -> &Vec<Column> {
        &self.table.columns
    }
}

impl std::ops::DerefMut for ColumnsMut<'_> {
    fn deref_mut(&mut self) -> &mut Vec<Column> {
        &mut self.table.columns
    }
}

impl Drop for ColumnsMut<'_> {
    fn drop(&mut self) {
        self.table.column_dependencies.0 = OnceLock::new();
        self.table.has_virtual_columns =
            self.table.columns.iter().any(|c| c.is_virtual_generated());
        self.table.has_generated_columns = self.table.columns.iter().any(Column::is_generated);
        self.table.logical_to_physical_map = BTreeTable::build_logical_to_physical_map(
            self.table.name.rules(),
            &self.table.columns,
            &self.table.primary_key_columns,
            self.table.has_rowid,
        );
    }
}

impl BTreeTable {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        rules: &'static dyn IdentRules,
        root_page: i64,
        name: String,
        primary_key_columns: Vec<(String, SortOrder)>,
        columns: Vec<Column>,
        characteristics: BTreeCharacteristics,
        unique_sets: Vec<UniqueSet>,
        foreign_keys: Vec<Arc<ForeignKey>>,
        check_constraints: Vec<CheckConstraint>,
        rowid_alias_conflict_clause: Option<ResolveType>,
    ) -> Self {
        let has_virtual_columns = columns.iter().any(|c| c.is_virtual_generated());
        let has_generated_columns = columns.iter().any(Column::is_generated);
        let has_rowid = characteristics.contains(BTreeCharacteristics::HAS_ROWID);
        let logical_to_physical_map =
            Self::build_logical_to_physical_map(rules, &columns, &primary_key_columns, has_rowid);
        let primary_key_constraint_name = unique_sets
            .iter()
            .find(|set| set.is_primary_key)
            .and_then(|set| set.constraint_name.clone());
        let primary_key_placement = if primary_key_columns.is_empty() {
            None
        } else {
            Some(match unique_sets.iter().find(|set| set.is_primary_key) {
                Some(set) => set.placement,
                // An INTEGER PRIMARY KEY has no unique set. It is a column
                // constraint when its one column is marked PRIMARY KEY.
                None if primary_key_columns.len() == 1
                    && columns.iter().any(|c| c.primary_key()) =>
                {
                    ConstraintPlacement::Column
                }
                None => ConstraintPlacement::Table,
            })
        };
        Self {
            root_page,
            name: Ident::with_rules(name, rules),
            primary_key_columns,
            primary_key_placement,
            columns,
            has_rowid,
            is_strict: characteristics.contains(BTreeCharacteristics::STRICT),
            has_autoincrement: characteristics.contains(BTreeCharacteristics::HAS_AUTOINCREMENT),
            unique_sets,
            foreign_keys,
            check_constraints,
            rowid_alias_conflict_clause,
            primary_key_constraint_name,
            has_virtual_columns,
            has_generated_columns,
            logical_to_physical_map,
            schema_order: None,
            column_dependencies: Default::default(),
        }
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub(crate) fn columns_mut(&mut self) -> ColumnsMut<'_> {
        ColumnsMut { table: self }
    }

    /// Create a table reference for TypeCheck where custom type columns have
    /// their `ty_str` replaced with the base type name.
    /// This ensures TypeCheck validates the encoded value against the
    /// correct base type (e.g., BLOB) rather than accepting any STRICT type via the wildcard arm.
    /// `only_columns`, when given, limits the check to these columns: the
    /// other columns get ANY. As in [Self::input_type_check_table_ref], this
    /// applies only to a table with custom types.
    pub(crate) fn type_check_table_ref(
        table: &Arc<BTreeTable>,
        schema: &Schema,
        only_columns: Option<&ColumnMask>,
    ) -> Arc<BTreeTable> {
        let has_custom = table
            .columns
            .iter()
            .any(|c| schema.column_has_custom_type(c, table.is_strict));
        if !has_custom {
            return Arc::clone(table);
        }
        let mut modified = (**table).clone();
        for (i, col) in modified.columns.iter_mut().enumerate() {
            if only_columns.is_some_and(|only| !only.get(i)) {
                col.ty_str = "ANY".to_string();
                col.override_affinity(Affinity::Blob);
            } else if col.is_array() {
                // Arrays are stored as record-format blobs.
                col.ty_str = "BLOB".to_string();
                col.override_affinity(Affinity::Blob);
            } else if let Ok(Some(resolved)) = schema.resolve_type(&col.ty_str, table.is_strict) {
                col.ty_str = resolved.primitive.to_uppercase();
                col.override_affinity(Affinity::None);
            }
        }
        Arc::new(modified)
    }

    /// Create a table ref for pre-encode TypeCheck that validates user input
    /// against the type's declared `value` input type (or base if not declared).
    /// For UPDATE, `only_columns` limits which columns are checked — non-SET
    /// columns hold encoded values and must be skipped (set to ANY).
    pub(crate) fn input_type_check_table_ref(
        table: &Arc<BTreeTable>,
        schema: &Schema,
        only_columns: Option<&ColumnMask>,
    ) -> Result<Arc<BTreeTable>> {
        let has_custom = table
            .columns
            .iter()
            .any(|c| schema.column_has_custom_type(c, table.is_strict));
        if !has_custom {
            return Ok(Arc::clone(table));
        }
        let mut modified = (**table).clone();
        for (i, col) in modified.columns.iter_mut().enumerate() {
            if let Some(only) = only_columns {
                if !only.get(i) {
                    col.ty_str = "ANY".to_string();
                    col.override_affinity(Affinity::Blob);
                    continue;
                }
            }
            if col.is_array() {
                // Pre-encode: user input can be text ('[1,2]') or blob (ARRAY[]),
                // so accept ANY here; the encoder handles conversion.
                col.ty_str = "ANY".to_string();
                col.override_affinity(Affinity::Blob);
            } else if let Some(resolved) = schema.resolve_type(&col.ty_str, table.is_strict)? {
                col.ty_str = schema.plain_input_type(&resolved)?.name().to_string();
            }
        }
        Ok(Arc::new(modified))
    }

    /// Fails when a column or a key of a UNIQUE or PRIMARY KEY constraint has a
    /// COLLATE and the column's type takes none (see [key_collation]).
    pub(crate) fn check_collates_are_allowed(&self, schema: &Schema) -> Result<()> {
        for column in &self.columns {
            let ty = column_type(column, self.is_strict, schema);
            key_collation(column.text_collation(), &ty, schema)?;
        }
        for key in self.unique_sets.iter().flat_map(|set| &set.columns) {
            if let Some((_, column)) = self.get_column(&key.name) {
                let ty = column_type(column, self.is_strict, schema);
                key_collation(key.collation, &ty, schema)?;
            }
        }
        Ok(())
    }

    /// Fails when a column of a UNIQUE, PRIMARY KEY or FOREIGN KEY of the
    /// table is lossy. See [Schema::check_column_can_be_key].
    pub(crate) fn check_keys_are_not_lossy(&self, schema: &Schema) -> Result<()> {
        for column in &self.columns {
            if self.is_key_column(column) {
                schema.check_column_can_be_key(column, self.is_strict)?;
            }
        }
        Ok(())
    }

    /// Fails when a STORED generated column has an array, STRUCT, or UNION type or reads a
    /// column that has one.
    pub(crate) fn check_stored_columns_have_no_composite_types(
        &self,
        schema: &Schema,
    ) -> Result<()> {
        let graph = self.column_graph()?;
        for (idx, column) in self.columns.iter().enumerate() {
            if !column.is_stored_generated() {
                continue;
            }
            let uses_custom_type = std::iter::once(idx)
                .chain(graph.dependencies[idx].iter())
                .any(|i| schema.column_has_composite_type(&self.columns[i], self.is_strict));
            if uses_custom_type {
                bail_parse_error!(
                    "stored generated columns cannot use array, STRUCT, or UNION types"
                );
            }
        }
        Ok(())
    }

    /// Whether `column` is part of a UNIQUE, PRIMARY KEY or FOREIGN KEY of the
    /// table.
    pub(crate) fn is_key_column(&self, column: &Column) -> bool {
        let name = column.name.as_str();
        let unique_columns = self
            .unique_sets
            .iter()
            .flat_map(|set| set.columns.iter().map(|key| key.name.as_str()));
        let foreign_columns = self
            .foreign_keys
            .iter()
            .flat_map(|fk| fk.child_columns.iter().map(String::as_str));
        unique_columns
            .chain(foreign_columns)
            .any(|key| crate::schema::ident::same(self.name.rules(), key, name))
    }

    /// Renames a column inside the UNIQUE, PRIMARY KEY and FOREIGN KEY lists.
    /// Does not touch the column itself.
    pub(crate) fn rename_column_in_keys(&mut self, old_name: &str, new_name: &str) {
        let rules = self.name.rules();
        for key in self.unique_sets.iter_mut().flat_map(|set| &mut set.columns) {
            if crate::schema::ident::same(rules, &key.name, old_name) {
                key.name = new_name.to_string();
            }
        }
        for foreign_key in &mut self.foreign_keys {
            if foreign_key
                .child_columns
                .iter()
                .any(|name| crate::schema::ident::same(rules, name, old_name))
            {
                let foreign_key = Arc::make_mut(foreign_key);
                for name in foreign_key.child_columns.iter_mut() {
                    if crate::schema::ident::same(rules, &*name, old_name) {
                        *name = new_name.to_string();
                    }
                }
            }
        }
    }

    /// What the schema does to a table when it loads it: fills in its custom
    /// types and applies the constraints of its domains. `schema` is the
    /// schema of the table's own database.
    pub(crate) fn resolve_types_and_domains(&mut self, schema: &Schema) -> Result<()> {
        self.resolve_custom_types(schema)?;
        self.propagate_domain_constraints(schema)
    }

    /// Fill in what custom type columns get from their type:
    /// - SQLite's name-based type/affinity rules use the BASE type instead of
    ///   the custom type name (e.g. "doubled" contains "DOUB" which would
    ///   incorrectly map to REAL instead of INTEGER).
    /// - Keys on the column use the order of its type, when it has one.
    pub(crate) fn resolve_custom_types(&mut self, schema: &Schema) -> Result<()> {
        if !self.is_strict {
            return Ok(());
        }
        for col in &mut self.columns {
            col.resolve_custom_type(schema)?;
        }
        Ok(())
    }

    /// Propagate domain NOT NULL and CHECK constraints to table columns.
    /// The table must not have the constraints of its domains yet.
    fn propagate_domain_constraints(&mut self, schema: &Schema) -> Result<()> {
        for column_index in 0..self.columns.len() {
            self.propagate_domain_constraints_of_column(schema, column_index)?;
        }
        Ok(())
    }

    /// Propagate domain NOT NULL and CHECK constraints to the column at
    /// `column_index`. If the type of the column resolves to a domain, this:
    /// - Sets the column's NOT NULL flag if any domain in the chain has NOT NULL
    /// - Adds domain CHECK constraints (with `value` rewritten to the column name)
    ///   to the table's check_constraints list
    pub(crate) fn propagate_domain_constraints_of_column(
        &mut self,
        schema: &Schema,
        column_index: usize,
    ) -> Result<()> {
        if !self.is_strict {
            return Ok(());
        }
        let col = &mut self.columns[column_index];
        let (not_null, checks) = schema.column_domain_constraints(col)?;
        if not_null {
            col.set_notnull(true);
        }
        self.check_constraints.try_extend(checks)?;
        Ok(())
    }

    /// The CHECK constraints that the definition of the table has: all of
    /// them except the ones that the schema copied from a domain.
    pub fn own_check_constraints(&self) -> impl Iterator<Item = &CheckConstraint> {
        self.check_constraints
            .iter()
            .filter(|check| check.domain.is_none())
    }

    /// Builds the column that `ALTER COLUMN` puts at `column_index`. A table-level
    /// PRIMARY KEY stays in the stored CREATE TABLE, so a column it names stays part of
    /// the key, and the new type decides whether the column is a rowid alias.
    pub(crate) fn column_for_alter(
        &self,
        column_index: usize,
        definition: &ColumnDefinition,
        schema: &Schema,
        dialect: &(impl crate::dialect::Dialect + ?Sized),
        typing: ColumnTyping<'_>,
    ) -> Result<Column> {
        let can_be_rowid_alias = definition
            .col_type
            .as_ref()
            .is_some_and(|ty| dialect.typing().can_be_rowid_alias(ty));
        let mut column = Column::from_definition(
            definition,
            FromDefinitionFlags::empty().with(FromDefinitionFlags::InStrictTable, self.is_strict),
            can_be_rowid_alias,
            typing,
        )?;
        if self.is_strict {
            column.resolve_custom_type(schema)?;
        }
        if self.columns()[column_index].primary_key()
            && self.primary_key_placement != Some(ConstraintPlacement::Column)
        {
            if column.is_generated() {
                bail_parse_error!(
                    "generated column \"{}\" cannot be part of the PRIMARY KEY",
                    definition.col_name.as_str()
                );
            }
            column.set_primary_key(true);
            column.set_rowid_alias(
                self.has_rowid
                    && self.primary_key_columns.len() == 1
                    && primary_key_is_row_id(
                        can_be_rowid_alias,
                        column.value_type(),
                        typing.typer,
                    )?,
            );
        }
        Ok(column)
    }

    pub fn get_rowid_alias_column(&self) -> Option<(usize, &Column)> {
        self.columns
            .iter()
            .enumerate()
            .find(|(_, column)| column.is_rowid_alias())
    }

    /// Whether `index` is the automatic index that enforces this table's
    /// PRIMARY KEY. An INTEGER PRIMARY KEY is the rowid and has no such index.
    pub(crate) fn is_primary_key_index(&self, index: &Index) -> bool {
        self.get_rowid_alias_column().is_none()
            && index
                .name
                .as_str()
                .starts_with(crate::util::PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
            && index.columns.len() == self.primary_key_columns.len()
            && index.columns.iter().zip(&self.primary_key_columns).all(
                |(index_col, (pk_col, _))| {
                    crate::schema::ident::same(self.name.rules(), &index_col.name, pk_col)
                },
            )
    }

    pub(crate) fn has_virtual_columns(&self) -> bool {
        self.has_virtual_columns
    }

    #[turso_macros::spec(ensures: |out| *out == self.columns.iter().any(Column::is_generated))]
    pub(crate) fn has_generated_columns(&self) -> bool {
        self.has_generated_columns
    }

    /// Build a `ColumnLayout` for this table's register mapping.
    pub(crate) fn column_layout(&self) -> Result<ColumnLayout, TryReserveError> {
        ColumnLayout::from_btree(self)
    }

    /// Returns the column position and column for a given column name.
    /// Returns None if the column name is not found.
    /// E.g. if table is CREATE TABLE t (a, b, c)
    /// then get_column("b") returns (1, &Column { .. })
    pub fn get_column(&self, name: &str) -> Option<(usize, &Column)> {
        self.columns
            .iter()
            .enumerate()
            .find(|(_, column)| crate::schema::ident::same(self.name.rules(), &column.name, name))
    }

    /// Builds a table from the SQLite text of its `CREATE TABLE`.
    /// `supports_namespaces` says whether the database supports namespaces, so
    /// that a foreign key may name the mangled name of a table of one.
    pub fn from_stored_sql(
        dialect: &(impl crate::dialect::Dialect + ?Sized),
        sql: &str,
        root_page: i64,
        supports_namespaces: bool,
    ) -> Result<BTreeTable> {
        let cmd = crate::dialect::parse_statement(dialect, sql)?;
        match cmd {
            Some(Cmd::Stmt(Stmt::CreateTable { tbl_name, body, .. })) => {
                Self::from_create_table_ast(
                    &tbl_name,
                    &body,
                    root_page,
                    supports_namespaces,
                    dialect.ident_rules(),
                    dialect,
                    // No search path: a stored definition qualifies each non-builtin type.
                    ColumnTyping {
                        typer: dialect.typer(None),
                        search_order: &[],
                        usage_role: &crate::UsageRole::none(),
                    },
                )
            }
            Some(Cmd::Stmt(Stmt::CreateVirtualTable(vtab))) => Err(LimboError::Corrupt(format!(
                "sqlite_schema root_page must be 0 for virtual table {}, got {root_page}",
                vtab.tbl_name.name.as_str()
            ))),
            other => Err(LimboError::Corrupt(format!(
                "sqlite_schema table row has unexpected SQL {sql:?}: parsed as {other:?}"
            ))),
        }
    }

    /// Build a table definition from an already-parsed `CREATE TABLE`
    /// statement. This is the single AST-to-table lowering path shared by
    /// [`BTreeTable::from_stored_sql`] and callers that hold a translated AST.
    pub fn from_create_table_ast(
        tbl_name: &ast::QualifiedName,
        body: &CreateTableBody,
        root_page: i64,
        supports_namespaces: bool,
        rules: &'static dyn IdentRules,
        dialect: &(impl crate::dialect::Dialect + ?Sized),
        typing: ColumnTyping<'_>,
    ) -> Result<BTreeTable> {
        // CREATE TABLE refused a stored table whose foreign key columns do
        // not match, so checking them when parsed finds nothing new.
        create_table(
            tbl_name.name.as_str(),
            body,
            root_page,
            supports_namespaces,
            rules,
            ForeignKeyColumnCountCheck::WhenParsed,
            dialect,
            typing,
        )
    }

    /// Reconstruct the SQL for the table.
    /// FIXME: this makes us incompatible with SQLite since sqlite stores the user-provided SQL as is in
    /// `sqlite_schema.sql`
    /// For example, if a user creates a table like: `CREATE TABLE t              (x)`, we store it as
    /// `CREATE TABLE t (x)`, whereas sqlite stores it with the original extra whitespace.
    pub fn to_sql(&self) -> String {
        self.to_sql_as(&self.name.key())
    }

    /// The `CREATE TABLE` text of the table under `name`: the mangled name
    /// when the text is written into a schema row of a namespace.
    pub fn to_sql_as(&self, name: &str) -> String {
        let mut sql = identity_table_sql_marker(
            self.columns
                .iter()
                .enumerate()
                .filter_map(|(position, column)| Some((position, column.identity?))),
        );
        sql.push_str(&format!("CREATE TABLE {} (", quote_ident(name)));
        let needs_pk_inline = self.primary_key_placement == Some(ConstraintPlacement::Column)
            && self.primary_key_columns.len() == 1
            && self
                .get_column(&self.primary_key_columns[0].0)
                .is_some_and(|(_, col)| col.primary_key())
            && self
                .primary_key_constraint_collation(&self.primary_key_columns[0].0)
                .is_none();
        let mut rendered_column_fks = 0;
        // Add columns
        for (i, column) in self.columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }

            let column_name = column.name.as_str();
            sql.push_str(&quote_ident(column_name));

            let written_ty_str = column.written_ty_str.as_deref().unwrap_or(&column.ty_str);
            if !written_ty_str.is_empty() {
                sql.push(' ');
                sql.push_str(written_ty_str);
                if !column.ty_params.is_empty() {
                    sql.push('(');
                    for (i, param) in column.ty_params.iter().enumerate() {
                        if i > 0 {
                            sql.push_str(", ");
                        }
                        sql.push_str(&param.to_string());
                    }
                    sql.push(')');
                }
                if column.array_dimensions() > 0 {
                    sql.push_str("[]");
                }
            }

            if column.notnull()
                && (column.explicit_notnull() || !self.primary_key_implies_not_null(column))
            {
                sql.push_str(" NOT NULL");
                push_on_conflict_clause(&mut sql, column.notnull_conflict_clause);
            }

            if column.unique() {
                sql.push_str(" UNIQUE");
                push_on_conflict_clause(&mut sql, self.inline_unique_conflict_clause(column_name));
            }
            if needs_pk_inline && column.primary_key() {
                if let Some(name) = &self.primary_key_constraint_name {
                    sql.push_str(" CONSTRAINT ");
                    sql.push_str(&quote_ident(name));
                }
                sql.push_str(" PRIMARY KEY");
                if !column.is_rowid_alias() && self.primary_key_columns[0].1 == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
                push_on_conflict_clause(&mut sql, self.primary_key_conflict_clause());
                if self.has_autoincrement && column.is_rowid_alias() {
                    sql.push_str(" AUTOINCREMENT");
                }
            }

            if let Some(default) = &column.default {
                sql.push(' ');
                sql.push_str(&ast::ColumnConstraint::Default(default.clone()).to_string());
            }

            push_collation(&mut sql, column.text_collation());

            push_generated_clause(&mut sql, column);

            // Add column-level CHECK constraints inline. The copy of a
            // CHECK of a domain is not in the definition of the table: a
            // load of the definition copies it again from the domain.
            for check_constraint in self.own_check_constraints() {
                if check_constraint.column.as_deref() == Some(column_name) {
                    sql.push(' ');
                    if let Some(name) = &check_constraint.name {
                        sql.push_str("CONSTRAINT ");
                        sql.push_str(&Name::exact(name.clone()).as_ident());
                        sql.push(' ');
                    }
                    sql.push_str(&check_constraint.sql());
                }
            }

            for fk in &self.foreign_keys {
                if fk.placement == ConstraintPlacement::Column
                    && crate::schema::ident::same(
                        self.name.rules(),
                        &fk.child_columns[0],
                        column_name,
                    )
                {
                    if let Some(name) = &fk.constraint_name {
                        sql.push_str(" CONSTRAINT ");
                        sql.push_str(&quote_ident(name));
                    }
                    sql.push_str(" REFERENCES ");
                    push_foreign_key_clause(&mut sql, fk);
                    rendered_column_fks += 1;
                }
            }
        }

        let has_table_pk = !self.primary_key_columns.is_empty();
        let push_table_pk = |sql: &mut String| {
            sql.push_str(", ");
            if let Some(name) = &self.primary_key_constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("PRIMARY KEY (");
            for (i, col) in self.primary_key_columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(&col.0));
                push_collation(sql, self.primary_key_constraint_collation(&col.0));
                if col.1 == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
                if self.has_autoincrement && self.primary_key_columns.len() == 1 {
                    sql.push_str(" AUTOINCREMENT");
                }
            }
            sql.push(')');
            push_on_conflict_clause(sql, self.primary_key_conflict_clause());
        };

        // Emit table-level PRIMARY KEY and UNIQUE constraints in `unique_sets` order so
        // `sqlite_autoindex_<table>_<N>` numbering matches the original schema on reopen.
        let mut emitted_table_pk = false;
        for unique_set in &self.unique_sets {
            if unique_set.is_primary_key {
                if !needs_pk_inline && has_table_pk {
                    push_table_pk(&mut sql);
                    emitted_table_pk = true;
                }
                continue;
            }
            // Skip a UNIQUE column constraint only when its column still carries `UNIQUE`
            // (if an earlier `ALTER COLUMN` cleared `column.unique()` while keeping the
            // `UniqueSet` and its autoindex, emit `UNIQUE (...)` so reopen consumes it).
            if unique_set.placement == ConstraintPlacement::Column
                && unique_set.columns.len() == 1
                && self
                    .get_column(&unique_set.columns[0].name)
                    .is_some_and(|(_, col)| col.unique())
            {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &unique_set.constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("UNIQUE (");
            for (i, unique_column) in unique_set.columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(&unique_column.name));
                push_collation(&mut sql, unique_column.collation);
                if unique_column.sort_order == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
            }
            sql.push(')');
            push_on_conflict_clause(&mut sql, unique_set.conflict_clause);
        }

        // Table-level PRIMARY KEYs that did not retain their own UniqueSet entry (e.g. a
        // rowid-alias `PRIMARY KEY(id)` or a duplicate `UNIQUE(a), PRIMARY KEY(a)`).
        if !needs_pk_inline && has_table_pk && !emitted_table_pk {
            push_table_pk(&mut sql);
        }

        turso_assert!(
            rendered_column_fks
                == self
                    .foreign_keys
                    .iter()
                    .filter(|fk| fk.placement == ConstraintPlacement::Column)
                    .count(),
            "every column-level foreign key names a column of its table"
        );
        for fk in &self.foreign_keys {
            if fk.placement == ConstraintPlacement::Column {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &fk.constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("FOREIGN KEY (");
            for (i, col) in fk.child_columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(col));
            }
            sql.push_str(") REFERENCES ");
            push_foreign_key_clause(&mut sql, fk);
        }

        // Add table-level CHECK constraints (column-level ones were emitted inline above)
        for check_constraint in &self.check_constraints {
            if check_constraint.column.is_some() {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &check_constraint.name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&Name::exact(name.clone()).as_ident());
                sql.push(' ');
            }
            sql.push_str(&check_constraint.sql());
        }

        sql.push(')');

        // Add STRICT keyword if this is a STRICT table
        if self.is_strict {
            sql.push_str(" STRICT");
        }
        if !self.has_rowid {
            if self.is_strict {
                sql.push_str(", WITHOUT ROWID");
            } else {
                sql.push_str(" WITHOUT ROWID");
            }
        }

        sql
    }

    fn inline_unique_conflict_clause(&self, column_name: &str) -> Option<ResolveType> {
        let is_single_column_set = |unique_set: &&UniqueSet| {
            unique_set.columns.len() == 1
                && crate::schema::ident::same(
                    self.name.rules(),
                    &unique_set.columns[0].name,
                    column_name,
                )
        };
        self.unique_sets
            .iter()
            .filter(is_single_column_set)
            .find(|unique_set| !unique_set.is_primary_key)
            .or_else(|| self.unique_sets.iter().find(is_single_column_set))
            .and_then(|unique_set| unique_set.conflict_clause)
    }

    fn primary_key_conflict_clause(&self) -> Option<ResolveType> {
        self.unique_sets
            .iter()
            .find(|unique_set| unique_set.is_primary_key)
            .map_or(self.rowid_alias_conflict_clause, |unique_set| {
                unique_set.conflict_clause
            })
    }

    fn primary_key_constraint_collation(&self, column_name: &str) -> Option<TextCollation> {
        self.unique_sets
            .iter()
            .find(|unique_set| unique_set.is_primary_key)
            .and_then(|unique_set| {
                unique_set
                    .columns
                    .iter()
                    .find(|column| column.name == column_name)
            })
            .and_then(|column| column.collation)
    }

    fn primary_key_implies_not_null(&self, column: &Column) -> bool {
        column.primary_key()
            && (column.is_rowid_alias()
                || self.is_strict
                || (!self.has_rowid && self.primary_key_columns.len() == 1))
    }

    #[inline]
    pub(crate) fn logical_to_physical_column(&self, logical: usize) -> usize {
        self.logical_to_physical_map[logical]
    }

    /// Returns the column stored at record offset `physical`, the reverse of
    /// [Self::logical_to_physical_column].
    pub(crate) fn column_at_physical_offset(&self, physical: usize) -> Option<&Column> {
        let logical = self
            .logical_to_physical_map
            .iter()
            .position(|&offset| offset == physical)?;
        self.columns.get(logical)
    }

    fn build_logical_to_physical_map(
        rules: &dyn IdentRules,
        columns: &[Column],
        primary_key_columns: &[(String, SortOrder)],
        has_rowid: bool,
    ) -> Vec<usize> {
        Self::try_build_logical_to_physical_map(rules, columns, primary_key_columns, has_rowid)
            .expect(crate::alloc::ALLOC_ERR_MSG)
    }

    fn try_build_logical_to_physical_map(
        rules: &dyn IdentRules,
        columns: &[Column],
        primary_key_columns: &[(String, SortOrder)],
        has_rowid: bool,
    ) -> Result<Vec<usize>, crate::alloc::TryReserveError> {
        let mut map = try_vec![usize::MAX; columns.len()]?;
        let mut physical = 0;

        if !has_rowid {
            for (pk_name, _) in primary_key_columns {
                let Some((pk_idx, col)) = columns
                    .iter()
                    .enumerate()
                    .find(|(_, col)| crate::schema::ident::same(rules, &col.name, pk_name))
                else {
                    continue;
                };
                if col.is_virtual_generated() || map[pk_idx] != usize::MAX {
                    continue;
                }
                map[pk_idx] = physical;
                physical += 1;
            }
        }

        for (idx, col) in columns.iter().enumerate() {
            if col.is_virtual_generated() || map[idx] != usize::MAX {
                continue;
            }
            map[idx] = physical;
            physical += 1;
        }

        for offset in &mut map {
            if *offset == usize::MAX {
                *offset = physical;
                physical += 1;
            }
        }
        Ok(map)
    }

    /// Refreshes the metadata of the columns, and finds cycles and self
    /// references in generated columns.
    pub(crate) fn prepare_generated_columns(&mut self) -> Result<()> {
        // Dropping the guard refreshes the metadata.
        drop(self.columns_mut());
        // A table without generated columns has no cycle, so column_graph()
        // builds its graph on first use.
        if self.has_generated_columns() {
            self.column_graph()?;
        }
        Ok(())
    }

    /// Removes each foreign key that has the column `column_name` among its
    /// child columns, for ALTER TABLE DROP COLUMN. Translation of the
    /// statement refuses the drop when such a foreign key must stay.
    pub(crate) fn drop_foreign_keys_of_column(&mut self, column_name: &str) {
        self.foreign_keys.retain(|fk| {
            !fk.child_columns
                .iter()
                .any(|child| crate::schema::ident::same(self.name.rules(), child, column_name))
        });
    }

    /// Replaces the column-level foreign keys of the column `column_name` with
    /// the `REFERENCES` clauses in `constraints`, keeps the `FOREIGN KEY (...)`
    /// table constraints, and numbers all the foreign keys of the table again
    /// with `renumber_foreign_keys`. `column_name` must already be a column of
    /// the table. On error, the table does not change.
    ///
    /// ALTER COLUMN calls this because its new definition replaces the old one
    /// in the stored SQL. ADD COLUMN calls it for the new column.
    #[turso_macros::spec(
        requires: self.get_column(column_name).is_some(),
        captures: self.foreign_keys.iter().map(Arc::as_ptr).collect::<Vec<_>>() as old_keys,
        ensures: |out| out.is_ok()
            || self.foreign_keys.iter().map(Arc::as_ptr).eq(old_keys.iter().copied()),
    )]
    pub(crate) fn replace_column_foreign_keys(
        &mut self,
        column_name: &str,
        constraints: &[ast::NamedColumnConstraint],
        supports_namespaces: bool,
    ) -> Result<()> {
        let rules = self.name.rules();
        let references = constraints
            .iter()
            .filter(|c| matches!(c.constraint, ast::ColumnConstraint::ForeignKey { .. }));

        // The rank only orders the keys of this column among themselves.
        // renumber_foreign_keys gives the final numbers.
        let mut new_foreign_keys = vec![];

        for (rank, constraint) in references.enumerate() {
            let fk = ForeignKey::from_column_constraint(
                column_name,
                constraint,
                rank,
                supports_namespaces,
                rules,
                // ALTER TABLE does not check the referenced table and columns.
                ForeignKeyColumnCountCheck::WhenParsed,
            )?;
            new_foreign_keys.push(Arc::new(fk));
        }

        self.foreign_keys.retain(|fk| {
            fk.placement == ConstraintPlacement::Table
                || !crate::schema::ident::same(rules, &fk.child_columns[0], column_name)
        });
        self.foreign_keys.extend(new_foreign_keys);
        self.renumber_foreign_keys();
        Ok(())
    }

    /// Sets the `decl_order` of each foreign key in declaration order: the
    /// `REFERENCES` clauses in column order, then the `FOREIGN KEY` table
    /// constraints. PRAGMA foreign_key_list takes its ids from `decl_order`,
    /// and the order of the parent-side actions comes from it
    /// (`Schema::resolved_fks_referencing`). CREATE TABLE, ADD COLUMN and
    /// ALTER COLUMN all call this, so the ids and the action order do not
    /// change when the database is opened again.
    ///
    /// `self.foreign_keys` has a different order: `create_table` puts the
    /// table constraints first, then the `REFERENCES` clauses in column order.
    /// This function puts `self.foreign_keys` in that order, so the foreign
    /// keys of the table after ALTER COLUMN are the same as after a reopen.
    /// The child-side checks go through the keys in this order
    /// (`Schema::resolved_fks_for_child`).
    fn renumber_foreign_keys(&mut self) {
        let mut foreign_keys = std::mem::replace(&mut self.foreign_keys, vec![]);
        foreign_keys.sort_by_key(|fk| match fk.placement {
            ConstraintPlacement::Column => {
                let (column_index, _) = self
                    .get_column(&fk.child_columns[0])
                    .expect("a REFERENCES clause is in the definition of a column of its table");

                (0, column_index, fk.decl_order)
            }
            ConstraintPlacement::Table => (1, 0, fk.decl_order),
        });

        for (decl_order, fk) in foreign_keys.iter_mut().enumerate() {
            if fk.decl_order != decl_order {
                Arc::make_mut(fk).decl_order = decl_order;
            }
        }

        // The sort put the REFERENCES clauses first. Move them after the
        // table constraints, where create_table puts them.
        let column_fk_count =
            foreign_keys.partition_point(|fk| fk.placement == ConstraintPlacement::Column);
        foreign_keys.rotate_left(column_fk_count);
        self.foreign_keys = foreign_keys;
    }

    /// Binds each generated column, CHECK constraint and DEFAULT that is not
    /// bound yet, for a statement that uses a copy of the table that the
    /// schema does not have, as ALTER TABLE does. The schema binds its own tables in
    /// [Schema::bind_schema_expressions].
    pub(crate) fn bind_expressions(
        &mut self,
        namespace: crate::namespace::NamespaceRef,
        resolver: &crate::translate::emitter::Resolver,
    ) -> Result<()> {
        let bind = |expr: &ast::Expr, table: &Table, kind: SelfReference| {
            let mut expr = expr.clone();
            crate::translate::expr::bind_self_reference(
                &mut expr,
                table,
                ast::TableInternalId::SELF_TABLE,
                namespace,
                kind,
                resolver,
            )
            .map(|()| expr)
        };
        let self_table = Table::BTree(Arc::new(self.clone()));
        for (pos, column) in self.columns.iter_mut().enumerate() {
            if column.default_bound.is_none() {
                column.bind_default(resolver)?;
            }
            if let GeneratedType::Virtual { expr, bound } | GeneratedType::Stored { expr, bound } =
                &mut column.generated_type
            {
                if bound.is_none() {
                    let mut expr = expr.as_ref().clone();
                    crate::translate::expr::bind_generated_column(
                        &mut expr,
                        &self_table,
                        pos,
                        ast::TableInternalId::SELF_TABLE,
                        namespace,
                        resolver,
                    )?;
                    *bound = Some(Box::new(expr));
                }
            }
        }
        for check in &mut self.check_constraints {
            if check.bound.is_none() {
                check.bound = Some(bind(&check.expr, &self_table, SelfReference::Check)?);
            }
        }
        Ok(())
    }

    fn column_graph(&self) -> Result<&GeneratedColGraph> {
        if let Some(graph) = self.column_dependencies.0.get() {
            return Ok(graph);
        }
        let graph = GeneratedColGraph::build(self.name.rules(), &self.columns)?;
        // we ignore a concurrent initialization, because OnceLock::get_or_try_init is still nightly-only
        let _ = self.column_dependencies.0.set(graph);
        Ok(self
            .column_dependencies
            .0
            .get()
            .expect("column_dependencies was just initialized"))
    }

    /// Returns an iterator over columns in topological (dependency) order. Processing
    /// columns in this order guarantees that all dependencies of generated columns are computed
    /// before the columns that reference them.
    pub(crate) fn columns_topo_sort(&self) -> Result<ColumnsTopologicalSort<'_>> {
        let topo = self.column_graph()?.topological_sort.try_to_vec()?;
        Ok(ColumnsTopologicalSort {
            columns: &self.columns,
            topological_sort: topo,
        })
    }

    #[cfg(test)]
    fn peek_column_dependencies(&self) -> Option<&GeneratedColGraph> {
        self.column_dependencies.0.get()
    }

    pub(crate) fn columns_affected_by_update(
        &self,
        updated_cols: impl IntoIterator<Item = usize>,
    ) -> Result<ColumnMask> {
        let graph = self.column_graph()?;
        let mut affected = ColumnMask::default();
        for i in updated_cols {
            affected.set(i)?;
            if i < graph.dependents.len() {
                let snapshot = graph.dependents[i].try_clone()?;
                affected.union_with(&snapshot)?;
            }
        }
        Ok(affected)
    }

    pub(crate) fn dependencies_of_columns(
        &self,
        targets: impl IntoIterator<Item = usize>,
    ) -> Result<ColumnMask> {
        let graph = self.column_graph()?;
        let mut deps = ColumnMask::default();
        for j in targets {
            if !self.columns[j].is_virtual_generated() {
                deps.set(j)?;
                continue;
            }
            for i in graph.dependencies[j].iter() {
                if !self.columns[i].is_virtual_generated() {
                    deps.set(i)?;
                }
            }
        }
        Ok(deps)
    }

    pub(crate) fn columns_with_dependencies(
        &self,
        targets: impl IntoIterator<Item = usize>,
    ) -> Result<ColumnMask> {
        let graph = self.column_graph()?;
        let mut columns = ColumnMask::default();
        for j in targets {
            columns.set(j)?;
            columns.union_with(&graph.dependencies[j])?;
        }
        Ok(columns)
    }
}

/// Appends `parent(cols) [actions]`: the part after `REFERENCES` that a
/// column constraint and a table constraint of a foreign key share.
fn push_foreign_key_clause(sql: &mut String, fk: &ForeignKey) {
    // The foreign key keeps the name of the parent without its namespace,
    // and a load of the SQL finds the namespace in the name again.
    sql.push_str(&quote_ident(&mangle_name(
        fk.parent_namespace,
        fk.parent_table.as_str(),
    )));
    if !fk.parent_columns.is_empty() {
        sql.push('(');
        for (i, col) in fk.parent_columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&quote_ident(col));
        }
        sql.push(')');
    }

    // Add ON DELETE/UPDATE actions, NoAction is default so just make empty in that case
    if fk.on_delete != RefAct::NoAction {
        sql.push_str(" ON DELETE ");
        sql.push_str(match fk.on_delete {
            RefAct::SetNull => "SET NULL",
            RefAct::SetDefault => "SET DEFAULT",
            RefAct::Cascade => "CASCADE",
            RefAct::Restrict => "RESTRICT",
            _ => "",
        });
    }
    if fk.on_update != RefAct::NoAction {
        sql.push_str(" ON UPDATE ");
        sql.push_str(match fk.on_update {
            RefAct::SetNull => "SET NULL",
            RefAct::SetDefault => "SET DEFAULT",
            RefAct::Cascade => "CASCADE",
            RefAct::Restrict => "RESTRICT",
            _ => "",
        });
    }
    if fk.deferred {
        sql.push_str(" DEFERRABLE INITIALLY DEFERRED");
    }
}

fn push_on_conflict_clause(sql: &mut String, conflict_clause: Option<ResolveType>) {
    let Some(conflict_clause) = conflict_clause else {
        return;
    };
    sql.push_str(match conflict_clause {
        ResolveType::Rollback => " ON CONFLICT ROLLBACK",
        ResolveType::Abort => " ON CONFLICT ABORT",
        ResolveType::Fail => " ON CONFLICT FAIL",
        ResolveType::Ignore => " ON CONFLICT IGNORE",
        ResolveType::Replace => " ON CONFLICT REPLACE",
    });
}

fn push_collation(sql: &mut String, collation: Option<TextCollation>) {
    let Some(collation) = collation else {
        return;
    };
    match collation {
        TextCollation::Binary => sql.push_str(" COLLATE BINARY"),
        TextCollation::NoCase => sql.push_str(" COLLATE NOCASE"),
        TextCollation::Rtrim => sql.push_str(" COLLATE RTRIM"),
        TextCollation::Locale(_) => {
            sql.push_str(" COLLATE ");
            sql.push_str(&quote_ident(&collation.name()));
        }
        TextCollation::Custom(_) => {
            // Custom collation is not allowed in schema definitions
        }
    };
}

fn push_generated_clause(sql: &mut String, column: &Column) {
    let (expr, stored) = match column.generated_type() {
        GeneratedType::Virtual { expr, .. } => (expr, false),
        GeneratedType::Stored { expr, .. } => (expr, true),
        GeneratedType::NotGenerated => return,
    };
    if column.generated_always {
        sql.push_str(" GENERATED ALWAYS");
    }
    sql.push_str(" AS (");
    sql.push_str(&expr.to_string());
    sql.push(')');
    if stored {
        sql.push_str(" STORED");
    }
}

/// Topologically sorted generated columns, yielding `(column_index, &Column)`.
pub(crate) struct ColumnsTopologicalSort<'a> {
    columns: &'a [Column],
    /// indices of `columns`
    topological_sort: Vec<usize>,
}

impl<'a> ColumnsTopologicalSort<'a> {
    pub fn iter(&self) -> impl Iterator<Item = (usize, &'a Column)> + '_ {
        self.topological_sort
            .iter()
            .map(|&idx| (idx, &self.columns[idx]))
    }

    pub(crate) fn retain_columns(mut self, columns: &ColumnMask) -> Self {
        self.topological_sort.retain(|&idx| columns.get(idx));
        self
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PseudoCursorType {
    pub column_count: usize,
}

impl PseudoCursorType {
    pub fn new() -> Self {
        Self { column_count: 0 }
    }

    pub(crate) fn new_with_columns(columns: impl AsRef<[Column]>) -> Self {
        Self {
            column_count: columns.as_ref().len(),
        }
    }
}

/// A derived table from a FROM clause subquery.
#[derive(Debug, Clone)]
pub struct FromClauseSubquery {
    /// The name of the derived table; uses the alias if available.
    pub name: String,
    /// The query plan for the derived table. Can be either a simple SelectPlan
    /// or a compound select (UNION/INTERSECT/EXCEPT).
    pub(crate) plan: Box<Plan>,
    /// The columns of the derived table.
    pub columns: Vec<Column>,
    /// The type of each column, computed once when the subquery is planned.
    /// Computing it on each reference would walk every nested subquery again,
    /// which takes exponential time in the nesting depth.
    pub(crate) column_types: Vec<ExprType>,
    /// The type the dialect assigns to each column, computed once when the
    /// subquery is planned, for the same reason as `column_types`.
    pub(crate) dialect_column_types: Vec<Option<crate::ast::DialectType>>,
    /// The columns whose name is not the name that the query gave them. It
    /// is empty for a parenthesized join, whose `parenthesized_join_columns`
    /// keep the names.
    pub(crate) renamed_columns: Vec<RenamedColumn>,
    /// Source names for a parenthesized join. SQLite stores these in
    /// `ExprList_item.zEName` when `selectExpander` handles `SF_NestedFrom`.
    ///
    /// Turso keeps the same data here because outer name binding sees this
    /// derived table, not the inner result expressions. Each item describes
    /// the column at the same position in `columns`.
    pub(crate) parenthesized_join_columns: Option<Vec<ParenthesizedJoinColumn>>,
    /// The start register for the result columns of the derived table;
    /// must be set before data is read from it.
    pub(crate) result_columns_start_reg: Option<usize>,
    /// The table cursor backing a materialized EphemeralTable representation of
    /// this subquery, if one was emitted.
    pub(crate) materialized_cursor_id: Option<CursorID>,
    /// CTE-specific materialization metadata, when this FROM-subquery is a CTE
    /// reference rather than an inline derived table.
    pub(crate) cte: Option<FromClauseSubqueryCteMetadata>,
    /// The rules that compare the names of the columns.
    pub(crate) rules: &'static dyn IdentRules,
}

/// Name data that an outer query can use through a parenthesized join.
#[derive(Debug, Clone)]
pub(crate) struct ParenthesizedJoinColumn {
    /// The name that SQLite keeps for later name binding.
    pub(crate) source: ParenthesizedJoinColumnSource,
    /// The ways in which an outer query can use this column.
    pub(crate) visibility: ParenthesizedJoinColumnVisibility,
}

/// This value tells how an outer query can read a column from a parenthesized join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParenthesizedJoinColumnVisibility {
    /// Bare names, qualified names, and `*` can use this column.
    Visible,
    /// Only a qualified name can use this column.
    QualifiedOnly,
    /// Bare and qualified names can use this column, but `*` omits it.
    HiddenFromStar,
}

/// The source name of a result column from a parenthesized join.
#[derive(Debug, Clone)]
pub(crate) enum ParenthesizedJoinColumnSource {
    /// SQLite inserts one name that represents all copies merged by `USING`.
    Using { column_name: String },
    /// Turso keeps these names separate because quoted names can contain dots.
    /// SQLite's dot-separated string cannot represent those names.
    Table {
        database_id: Option<usize>,
        table_name: String,
        column_name: String,
    },
    /// An implicit rowid keeps its table name but matches each rowid alias.
    RowId {
        database_id: Option<usize>,
        table_name: String,
    },
}

impl ParenthesizedJoinColumnSource {
    pub(crate) fn matches_table(
        &self,
        rules: &dyn IdentRules,
        database_id: Option<usize>,
        table_name: &str,
    ) -> bool {
        match self {
            Self::Using { .. } => false,
            Self::Table {
                database_id: saved_database,
                table_name: saved_table,
                ..
            }
            | Self::RowId {
                database_id: saved_database,
                table_name: saved_table,
            } => {
                database_id.is_none_or(|database| *saved_database == Some(database))
                    && ident::same(rules, saved_table, table_name)
            }
        }
    }

    pub(crate) fn matches_column_name(&self, rules: &dyn IdentRules, column_name: &str) -> bool {
        match self {
            Self::Using {
                column_name: saved_column,
            }
            | Self::Table {
                column_name: saved_column,
                ..
            } => ident::same(rules, saved_column, column_name),
            Self::RowId { .. } => ROWID_STRS
                .iter()
                .any(|name| name.eq_ignore_ascii_case(column_name)),
        }
    }

    pub(crate) fn is_rowid(&self) -> bool {
        matches!(self, Self::RowId { .. })
    }

    pub(crate) fn is_using(&self) -> bool {
        matches!(self, Self::Using { .. })
    }
}

/// The one-row table read by the recursive part of a recursive CTE.
#[derive(Debug, Clone)]
pub struct RecursiveCteInput {
    pub name: String,
    pub columns: Vec<Column>,
    /// The type of each column: the type the CTE's first SELECT gives it, as in
    /// PostgreSQL.
    pub(crate) column_types: Vec<ExprType>,
    /// The columns whose name is not the name that the query gave them.
    pub(crate) renamed_columns: Vec<RenamedColumn>,
    /// The rules that compare the names of the columns.
    pub(crate) rules: &'static dyn IdentRules,
}

/// A column of a subquery whose name is not the name that the query gave it.
/// Of two columns with the same name, the later one gets a suffix: the second
/// `a` is `a:1`.
#[derive(Debug, Clone)]
pub(crate) struct RenamedColumn {
    /// The position of the column among the columns of the subquery.
    pub(crate) index: usize,
    /// The name that the query gave the column.
    pub(crate) name_in_query: String,
}

#[derive(Debug, Clone, Copy)]
pub struct FromClauseSubqueryCteMetadata {
    /// Identity shared by all references to the same CTE definition.
    pub id: usize,
    /// True when more than one read in the same query tree can reuse one
    /// materialized result for this CTE.
    pub(crate) shared_materialization: bool,
    /// True for explicit WITH ... AS MATERIALIZED.
    pub(crate) materialize_hint: bool,
}

impl FromClauseSubquery {
    pub(crate) fn cte_id(&self) -> Option<usize> {
        self.cte.map(|cte| cte.id)
    }

    pub(crate) fn materialize_hint(&self) -> bool {
        self.cte.is_some_and(|cte| cte.materialize_hint)
    }

    fn shared_materialization(&self) -> bool {
        self.cte.is_some_and(|cte| cte.shared_materialization)
    }

    pub(crate) fn set_shared_materialization(&mut self, shared: bool) {
        if let Some(cte) = &mut self.cte {
            cte.shared_materialization = shared;
        }
    }

    /// Shared CTE references and explicit MATERIALIZED hints both force a
    /// table-backed materialization that can be scanned or probed later.
    pub(crate) fn requires_table_materialization(&self) -> bool {
        self.shared_materialization() || self.materialize_hint()
    }

    /// Only simple single-reference SELECT subqueries can safely use their
    /// synthesized seek index as the storage target directly. Compound
    /// subqueries still need table-backed storage so their set-operation
    /// semantics are preserved before any later SEARCH shape is chosen.
    pub(crate) fn supports_direct_index_materialization(&self) -> bool {
        matches!(self.plan.as_ref(), Plan::Select(_)) && !self.requires_table_materialization()
    }
}

/// Extract all column name references from an expression as a set.
/// `expr` is a schema expression as written, which names its columns.
//TODO all this usage of [normalize_ident] should be replaced with a proper [Identifier] domain type.
pub fn collect_column_dependencies_of_expr(rules: &dyn IdentRules, expr: &Expr) -> HashSet<String> {
    let mut refs = HashSet::default();

    let _ = walk_expr(expr, &mut |e| match e {
        Expr::Id(name) | Expr::Name(name) => {
            refs.insert(normalize_ident(rules, name.as_str()));
            Ok(WalkControl::Continue)
        }
        Expr::Qualified(_, col) | Expr::DoublyQualified(_, _, col) => {
            refs.insert(normalize_ident(rules, col.as_str()));
            Ok(WalkControl::Continue)
        }
        Expr::Subquery(_)
        | Expr::Exists(_)
        | Expr::InTable { .. }
        | Expr::SubqueryResult { .. } => Ok(WalkControl::SkipChildren),
        _ => Ok(WalkControl::Continue),
    });

    refs
}

/// Sets in `out` the position in `columns` of each column that `expr`, a
/// generation expression as written, names.
fn collect_column_dependencies_of_gencol(
    rules: &dyn IdentRules,
    expr: &Expr,
    columns: &[Column],
    out: &mut BitSet,
) {
    let _ = walk_expr(expr, &mut |e| {
        match e {
            Expr::Id(name) | Expr::Name(name) => {
                if let Some(idx) = find_column_index_by_name(rules, columns, name.as_str()) {
                    out.set(idx)?;
                }
            }
            Expr::Qualified(_, col) | Expr::DoublyQualified(_, _, col) => {
                if let Some(idx) = find_column_index_by_name(rules, columns, col.as_str()) {
                    out.set(idx)?;
                }
            }
            // A subquery reads no column of this row. CREATE TABLE refuses it
            // when it binds the expression, after the table is built.
            Expr::Subquery(_)
            | Expr::Exists(_)
            | Expr::InTable { .. }
            | Expr::SubqueryResult { .. } => return Ok(WalkControl::SkipChildren),
            _ => {}
        }
        Ok(WalkControl::Continue)
    });
}

fn find_column_index_by_name(
    rules: &dyn IdentRules,
    columns: &[Column],
    col_name: &str,
) -> Option<usize> {
    columns
        .iter()
        .position(|col| ident::same(rules, &col.name, col_name))
}

/// Peel an optional `COLLATE` wrapper off a PRIMARY KEY / UNIQUE table
/// constraint column, e.g. `PRIMARY KEY(a COLLATE NOCASE)`, returning the
/// inner expression and the resolved collation.
fn constraint_column_collation(expr: &Expr) -> Result<(&Expr, Option<TextCollation>)> {
    match expr {
        Expr::Collate(inner, collation_name) => {
            let collation_seq = TextCollation::new(collation_name.as_str())?;
            if collation_seq.is_custom() {
                crate::bail_parse_error!(
                    "custom collations are not supported in schema definitions"
                );
            }
            Ok((inner.as_ref(), Some(collation_seq)))
        }
        _ => Ok((expr, None)),
    }
}

/// `supports_namespaces` says whether the database supports namespaces, so that
/// a foreign key may name the mangled name of a table of one.
/// `fk_column_count_check` says when a foreign key whose column lists differ
/// in length is refused.
#[expect(clippy::too_many_arguments)]
pub fn create_table(
    tbl_name: &str,
    body: &CreateTableBody,
    root_page: i64,
    supports_namespaces: bool,
    rules: &'static dyn IdentRules,
    fk_column_count_check: ForeignKeyColumnCountCheck,
    dialect: &(impl crate::dialect::Dialect + ?Sized),
    typing: ColumnTyping<'_>,
) -> Result<BTreeTable> {
    trace!("Creating table {}", tbl_name);
    let has_rowid;
    let mut has_autoincrement = false;
    let mut primary_key_columns = vec![];
    let mut primary_key_placement = None;
    let mut foreign_keys = vec![];
    let mut check_constraints = vec![];
    let mut cols: Vec<Column> = vec![];
    let is_strict: bool;
    let mut unique_sets_columns: Vec<UniqueSet> = vec![];
    let mut unique_sets_constraints: Vec<UniqueSet> = vec![];
    match body {
        CreateTableBody::ColumnsAndConstraints {
            columns,
            constraints,
            options,
        } => {
            has_rowid = !options.contains_without_rowid();
            is_strict = options.contains_strict();
            // The table keeps its columns for as long as the schema has it, and
            // each definition makes one column. A list that grows as the columns
            // are pushed has room for at least four, and doubles its room when
            // it is full.
            cols.try_reserve_exact(columns.len())?;

            // we need to preserve order of unique sets definition
            // but also, we analyze constraints first in order to check PRIMARY KEY constraint and recognize rowid alias properly
            // that's why we maintain 2 unique_set sequences and merge them together in the end

            for c in constraints {
                if let ast::TableConstraint::PrimaryKey {
                    columns,
                    auto_increment,
                    conflict_clause,
                } = &c.constraint
                {
                    if !primary_key_columns.is_empty() {
                        crate::bail_parse_error!(
                            "table \"{}\" has more than one primary key",
                            tbl_name
                        );
                    }
                    primary_key_placement = Some(ConstraintPlacement::Table);
                    if *auto_increment {
                        has_autoincrement = true;
                    }
                    let mut pk_unique_set_columns = Vec::try_with_capacity_ext(columns.len())?;
                    for column in columns {
                        let (expr, collation) = constraint_column_collation(column.expr.as_ref())?;
                        let col_name = match expr {
                            Expr::Id(id) => normalize_ident(rules, id.as_str()),
                            Expr::Literal(Literal::True) => "true".to_owned(),
                            Expr::Literal(Literal::False) => "false".to_owned(),
                            Expr::Literal(Literal::String(value)) => {
                                value.trim_matches('\'').to_owned()
                            }
                            expr => {
                                bail_parse_error!("unsupported primary key expression: {}", expr)
                            }
                        };
                        let sort_order = column.order.unwrap_or(SortOrder::Asc);
                        pk_unique_set_columns.try_push(UniqueSetColumn {
                            name: col_name.clone(),
                            sort_order,
                            collation,
                            nulls_order: column.nulls,
                        })?;
                        primary_key_columns.try_push((col_name, sort_order))?;
                    }
                    unique_sets_constraints.try_push(UniqueSet {
                        columns: pk_unique_set_columns,
                        is_primary_key: true,
                        placement: ConstraintPlacement::Table,
                        conflict_clause: *conflict_clause,
                        constraint_name: c.name.as_ref().map(|n| n.as_str().to_owned()),
                    })?;
                } else if let ast::TableConstraint::Unique { .. } = &c.constraint {
                    unique_sets_constraints.try_push(UniqueSet::from_table_constraint(c)?)?;
                } else if let ast::TableConstraint::ForeignKey { .. } = &c.constraint {
                    let fk = ForeignKey::from_table_constraint(
                        tbl_name,
                        c,
                        // Ranks the table constraints among themselves;
                        // renumber_foreign_keys gives the final numbers.
                        foreign_keys.len(),
                        supports_namespaces,
                        rules,
                        fk_column_count_check,
                    )?;
                    foreign_keys.try_push(Arc::new(fk))?;
                } else if let ast::TableConstraint::Check { expr, source } = &c.constraint {
                    check_constraints.try_push(CheckConstraint::new(
                        c.name.as_ref(),
                        expr,
                        source.as_deref(),
                        None,
                    ))?;
                }
            }

            // Due to a bug in SQLite, this check is needed to maintain backwards compatibility with rowid alias
            // SQLite docs: https://sqlite.org/lang_createtable.html#rowids_and_the_integer_primary_key
            // Issue: https://github.com/tursodatabase/turso/issues/3665
            let mut primary_key_desc_columns_constraint = false;

            for ast::ColumnDefinition {
                col_name,
                col_type,
                constraints,
            } in columns
            {
                let name = col_name.as_str().to_string();
                // Regular sqlite tables have an integer rowid that uniquely identifies a row.
                // Even if you create a table with a column e.g. 'id INT PRIMARY KEY', there will still
                // be a separate hidden rowid, and the 'id' column will have a separate index built for it.
                //
                // However:
                // A column defined as exactly INTEGER PRIMARY KEY is a rowid alias, meaning that the rowid
                // and the value of this column are the same.
                // https://www.sqlite.org/lang_createtable.html#rowids_and_the_integer_primary_key
                let ty_str = col_type
                    .as_ref()
                    .map(|t| column_declared_type(&t.name))
                    .unwrap_or_default();

                let ty_params: std::vec::Vec<Box<Expr>> = match col_type {
                    Some(ast::Type {
                        size: Some(ast::TypeSize::MaxSize(ref expr)),
                        ..
                    }) => std::vec![expr.clone()],
                    Some(ast::Type {
                        size: Some(ast::TypeSize::TypeSize(ref e1, ref e2)),
                        ..
                    }) => std::vec![e1.clone(), e2.clone()],
                    _ => std::vec::Vec::new(),
                };

                let mut typename_exactly_integer = false;
                let ty = match col_type {
                    Some(written_type) => {
                        typename_exactly_integer =
                            dialect.typing().can_be_rowid_alias(written_type);
                        type_from_name(&ty_str).0
                    }
                    None => Type::Null,
                };

                let mut default = None;
                let mut generated: Option<Box<Expr>> = None;
                let mut generated_stored = false;
                let mut identity_col = None;
                let mut primary_key = false;
                let mut notnull = false;
                let mut explicit_notnull = false;
                let mut notnull_conflict_clause = None;
                let mut order = SortOrder::Asc;
                let mut unique = false;
                let mut collation = None;
                // Type the column first. The constraint loop skips COLLATE for a typed column.
                let value_type = declared_value_type(
                    col_name.as_str(),
                    col_type.as_ref(),
                    constraints,
                    is_strict,
                    typing,
                )?;
                for c_def in constraints {
                    match &c_def.constraint {
                        ast::ColumnConstraint::Check { expr, source } => {
                            check_constraints.try_push(CheckConstraint::new(
                                c_def.name.as_ref(),
                                expr,
                                source.as_deref(),
                                Some(&name),
                            ))?;
                        }
                        ast::ColumnConstraint::Generated { expr, typ, .. } => {
                            generated = Some(expr.clone());
                            generated_stored = typ
                                .as_ref()
                                .is_some_and(|t| matches!(t, ast::GeneratedColumnType::Stored));
                        }
                        ast::ColumnConstraint::PrimaryKey {
                            order: o,
                            auto_increment,
                            conflict_clause,
                            ..
                        } => {
                            if !primary_key_columns.is_empty() {
                                crate::bail_parse_error!(
                                    "table \"{}\" has more than one primary key",
                                    tbl_name
                                );
                            }
                            primary_key = true;
                            primary_key_placement = Some(ConstraintPlacement::Column);
                            if *auto_increment {
                                has_autoincrement = true;
                            }
                            if let Some(o) = o {
                                order = *o;
                            }
                            unique_sets_columns.try_push(UniqueSet {
                                columns: try_vec![UniqueSetColumn {
                                    name: name.clone(),
                                    sort_order: order,
                                    collation: None,
                                    nulls_order: None,
                                }]?,
                                is_primary_key: true,
                                placement: ConstraintPlacement::Column,
                                conflict_clause: *conflict_clause,
                                constraint_name: c_def.name.as_ref().map(|n| n.as_str().to_owned()),
                            })?;
                        }
                        ast::ColumnConstraint::NotNull {
                            nullable,
                            conflict_clause,
                            ..
                        } => {
                            notnull = !nullable;
                            explicit_notnull = !nullable;
                            notnull_conflict_clause = *conflict_clause;
                        }
                        ast::ColumnConstraint::Default(ref expr) => {
                            default = Some(
                                translate_ident_to_string_literal(expr)
                                    .unwrap_or_else(|| expr.clone()),
                            );
                        }
                        ast::ColumnConstraint::Unique(conflict) => {
                            unique = true;
                            unique_sets_columns.try_push(UniqueSet {
                                columns: try_vec![UniqueSetColumn {
                                    name: name.clone(),
                                    sort_order: order,
                                    collation: None,
                                    nulls_order: None,
                                }]?,
                                is_primary_key: false,
                                placement: ConstraintPlacement::Column,
                                conflict_clause: *conflict,
                                constraint_name: c_def.name.as_ref().map(|n| n.as_str().to_owned()),
                            })?;
                        }
                        // The typer already read the collation with the type.
                        ast::ColumnConstraint::Collate { .. } if value_type.is_some() => {}
                        ast::ColumnConstraint::Collate { ref collation_name } => {
                            let collation_seq = TextCollation::new(collation_name.as_str())?;
                            if collation_seq.is_custom() {
                                crate::bail_parse_error!(
                                    "custom collations are not supported in schema definitions"
                                );
                            }
                            collation = Some(collation_seq);
                        }
                        ast::ColumnConstraint::ForeignKey { .. } => {
                            let fk = ForeignKey::from_column_constraint(
                                &name,
                                c_def,
                                // Ranks the REFERENCES clauses of one column
                                // among themselves; renumber_foreign_keys gives
                                // the final numbers.
                                foreign_keys.len(),
                                supports_namespaces,
                                rules,
                                fk_column_count_check,
                            )?;
                            foreign_keys.try_push(Arc::new(fk))?;
                        }
                        ast::ColumnConstraint::Identity(kind) => {
                            identity_col = Some(*kind);
                        }
                    }
                }

                if let Some(ref gen_expr) = generated {
                    if primary_key {
                        bail_parse_error!(
                            "generated column \"{}\" cannot be part of the PRIMARY KEY",
                            name
                        );
                    }
                    if default.is_some() {
                        bail_parse_error!(
                            "generated column \"{}\" cannot have a DEFAULT value",
                            name
                        );
                    }

                    let referenced_cols = collect_column_dependencies_of_expr(rules, gen_expr);
                    let current_col_name = normalize_ident(rules, &name);

                    if referenced_cols.iter().any(|c| c == &current_col_name) {
                        bail_parse_error!("generated column \"{}\" cannot reference itself", name);
                    }
                }

                if primary_key {
                    primary_key_columns.try_push((name.clone(), order))?;
                    if order == SortOrder::Desc {
                        primary_key_desc_columns_constraint = true;
                    }
                } else if primary_key_columns
                    .iter()
                    .any(|(col_name, _)| ident::same(rules, col_name, &name))
                {
                    if generated.is_some() {
                        crate::bail_parse_error!(
                            "generated column \"{}\" cannot be part of the PRIMARY KEY",
                            name
                        );
                    }
                    primary_key = true;
                }

                let flags = ColDefFlags::empty()
                    .with(ColDefFlags::InStrictTable, is_strict)
                    .with(ColDefFlags::PrimaryKey, primary_key)
                    .with(
                        ColDefFlags::RowIdAlias,
                        primary_key
                            && !primary_key_desc_columns_constraint
                            && primary_key_is_row_id(
                                typename_exactly_integer,
                                value_type,
                                typing.typer,
                            )?,
                    )
                    .with(ColDefFlags::NotNull, notnull)
                    .with(ColDefFlags::ExplicitNotNull, explicit_notnull)
                    .with(ColDefFlags::Unique, unique);

                let gen_type = generated.map(|expr| GeneratedType::new(expr, generated_stored));
                let mut col = Column::new(
                    name,
                    ty_str,
                    default,
                    gen_type,
                    ty,
                    collation,
                    ColDef {
                        flags,
                        notnull_conflict_clause,
                    },
                );
                col.generated_always = constraints.iter().any(|c| {
                    matches!(
                        c.constraint,
                        ast::ColumnConstraint::Generated {
                            generated_always: true,
                            ..
                        }
                    )
                });
                col.identity = identity_col;
                col.ty_params = ty_params.into_boxed_slice();
                if let Some(t) = col_type.as_ref() {
                    col.apply_written_type(t);
                }
                if let Some(value_type) = value_type {
                    col.set_value_type(value_type);
                }
                cols.try_push(col)?;
            }
        }
        CreateTableBody::AsSelect(_) => {
            crate::bail_parse_error!("CREATE TABLE AS SELECT is not supported")
        }
    };

    // flip is_rowid_alias back to false if the table has multiple primary key columns
    // or if the table has no rowid
    if !has_rowid || primary_key_columns.len() > 1 {
        for col in cols.iter_mut() {
            col.set_rowid_alias(false);
        }
    }

    if has_autoincrement {
        // only allow integers
        if primary_key_columns.len() != 1 {
            crate::bail_parse_error!("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
        }

        let pk_col_name = &primary_key_columns[0].0;
        let pk_col = cols
            .iter()
            .find(|c| ident::same(rules, &c.name, pk_col_name));

        if let Some(col) = pk_col {
            if col.ty() != Type::Integer {
                crate::bail_parse_error!("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
            }
        }
    }

    // concat unqiue_sets collected from column definitions and constraints in correct order
    let mut unique_sets = unique_sets_columns
        .into_iter()
        .chain(unique_sets_constraints)
        .try_collect::<Vec<_>>()?;
    // Capture PK conflict clause before the rowid-alias UniqueSet is removed.
    let primary_key_conflict_clause = unique_sets
        .iter()
        .find(|us| us.is_primary_key)
        .and_then(|us| us.conflict_clause);
    let mut primary_key_is_rowid_alias = false;
    let primary_key_constraint_name = unique_sets
        .iter()
        .find(|set| set.is_primary_key)
        .and_then(|set| set.constraint_name.clone());
    for col in cols.iter() {
        if col.is_rowid_alias() {
            // Unique sets are used for creating automatic indexes. An index is not created for a rowid alias PRIMARY KEY.
            // However, an index IS created for a rowid alias UNIQUE, e.g. CREATE TABLE t(x INTEGER PRIMARY KEY, UNIQUE(x))
            let unique_set_w_only_rowid_alias = unique_sets.iter().position(|us| {
                us.is_primary_key
                    && us.columns.len() == 1
                    && crate::schema::ident::same(
                        rules,
                        &us.columns.first().unwrap().name,
                        col.name.as_str(),
                    )
            });
            if let Some(u) = unique_set_w_only_rowid_alias {
                unique_sets.remove(u);
                primary_key_is_rowid_alias = true;
            }
        }
    }
    // The conflict clause of the PRIMARY KEY applies to the rowid only when the PRIMARY KEY is
    // the rowid (an INTEGER PRIMARY KEY) or the table has no rowid. Any other PRIMARY KEY is
    // enforced by an automatic index that carries its own clause, and a collision on the
    // implicit rowid of such a table is a separate constraint with the default action ABORT.
    let rowid_alias_conflict_clause = if primary_key_is_rowid_alias || !has_rowid {
        primary_key_conflict_clause
    } else {
        None
    };

    let mut table = BTreeTable {
        root_page,
        name: Ident::with_rules(tbl_name.to_string(), rules),
        has_rowid,
        primary_key_columns,
        primary_key_placement,
        has_autoincrement,
        columns: cols,
        is_strict,
        foreign_keys,
        unique_sets: {
            // If there are any unique sets that have identical column names in the same order (even if they are PRIMARY KEY and UNIQUE and have different sort orders), remove the duplicates.
            // Examples:
            // PRIMARY KEY (a, b) and UNIQUE (a desc, b) are the same
            // PRIMARY KEY (a, b) and UNIQUE (b, a) are not the same
            // Using a n^2 monkey algorithm here because n is small, CPUs are fast, life is short, and most importantly:
            // we want to preserve the order of the sets -- automatic index names in sqlite_schema must be in definition order.
            let mut i = 0;
            while i < unique_sets.len() {
                let mut j = i + 1;
                while j < unique_sets.len() {
                    if unique_sets[i].has_same_columns(&unique_sets[j], rules) {
                        // SQLite rejects duplicate constraints on the same columns when both
                        // specify ON CONFLICT with different resolve types.
                        if let (Some(a), Some(b)) = (
                            unique_sets[i].conflict_clause,
                            unique_sets[j].conflict_clause,
                        ) {
                            if a != b {
                                crate::bail_parse_error!(
                                    "conflicting ON CONFLICT clauses specified"
                                );
                            }
                        }
                        unique_sets.remove(j);
                    } else {
                        j += 1;
                    }
                }
                i += 1;
            }
            unique_sets
        },
        check_constraints,
        rowid_alias_conflict_clause,
        primary_key_constraint_name,
        has_virtual_columns: false,
        has_generated_columns: false,
        logical_to_physical_map: vec![],
        schema_order: None,
        column_dependencies: Default::default(),
    };
    table.renumber_foreign_keys();
    table.prepare_generated_columns()?;
    if table.is_strict {
        for column in table.columns.iter_mut() {
            if column.primary_key() && !column.is_rowid_alias() {
                column.set_notnull(true);
            }
        }
    }
    if !table.has_rowid {
        if table.primary_key_columns.is_empty() {
            crate::bail_parse_error!("PRIMARY KEY missing on table {}", table.name.key());
        }
        for (pk_name, _) in &table.primary_key_columns {
            let Some((_, col)) = table.get_column(pk_name) else {
                crate::bail_parse_error!(
                    "PRIMARY KEY column {pk_name} not found in table {}",
                    table.name.key()
                );
            };
            if !col.notnull() {
                let Some(idx) = table.get_column(pk_name).map(|(idx, _)| idx) else {
                    unreachable!("PRIMARY KEY column should exist");
                };
                table.columns[idx].set_notnull(true);
            }
        }
    }
    table.logical_to_physical_map = BTreeTable::build_logical_to_physical_map(
        rules,
        &table.columns,
        &table.primary_key_columns,
        table.has_rowid,
    );
    Ok(table)
}

/// SQLite treats bare identifiers in DEFAULT clauses as string literals.
/// E.g., `DEFAULT hello` becomes the string "hello", not a column reference.
pub(crate) fn translate_ident_to_string_literal(expr: &Expr) -> Option<Box<Expr>> {
    match expr {
        Expr::Name(name) | Expr::Id(name) => {
            Some(Box::new(Expr::Literal(Literal::String(name.as_literal()))))
        }
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct ForeignKey {
    pub constraint_name: Option<String>,
    /// Columns in this table (child side), spelled as the `FOREIGN KEY (...)`
    /// clause or the column definition wrote them. Compare them without case.
    /// Never empty (validated at parse time).
    pub child_columns: Box<[String]>,
    /// The referenced (parent) table, as the REFERENCES clause wrote its
    /// name.
    pub parent_table: Ident,
    /// The namespace of the parent table, within the child's database.
    pub parent_namespace: NamespaceId,
    /// Parent-side referenced columns. Empty means "use parent's PRIMARY KEY".
    pub parent_columns: Box<[String]>,
    pub on_delete: RefAct,
    pub on_update: RefAct,
    /// DEFERRABLE INITIALLY DEFERRED
    pub deferred: bool,
    /// Declaration order among this table's foreign key constraints.
    ///
    /// SQLite reports PRAGMA foreign_key_list rows in reverse declaration order.
    pub decl_order: usize,
    /// Whether the key is a `REFERENCES` clause in the definition of its one
    /// child column, or a `FOREIGN KEY (...)` table constraint. DROP COLUMN
    /// drops a column constraint together with its column.
    pub placement: ConstraintPlacement,
}
#[inline]
fn fk_mismatch_err(child: &str, parent: &str) -> crate::LimboError {
    crate::LimboError::ForeignKeyConstraint(format!(
        "foreign key mismatch - \"{child}\" referencing \"{parent}\""
    ))
}

impl UniqueSet {
    /// Builds the set of a table constraint such as `UNIQUE (a, b)`.
    pub(crate) fn from_table_constraint(constraint: &ast::NamedTableConstraint) -> Result<Self> {
        let ast::TableConstraint::Unique {
            columns,
            conflict_clause,
        } = &constraint.constraint
        else {
            unreachable!("from_table_constraint called with a constraint that is not UNIQUE");
        };
        let mut unique_columns = Vec::try_with_capacity_ext(columns.len())?;
        for column in columns {
            let (expr, collation) = constraint_column_collation(column.expr.as_ref())?;
            let col_name = match expr {
                Expr::Id(id) => id.as_str().to_string(),
                Expr::Literal(Literal::True) => "true".to_owned(),
                Expr::Literal(Literal::False) => "false".to_owned(),
                Expr::Literal(Literal::String(value)) => value.trim_matches('\'').to_owned(),
                expr => {
                    bail_parse_error!("unsupported unique key expression: {}", expr)
                }
            };
            unique_columns.try_push(UniqueSetColumn {
                name: col_name,
                sort_order: column.order.unwrap_or(SortOrder::Asc),
                collation,
                nulls_order: column.nulls,
            })?;
        }
        Ok(UniqueSet {
            columns: unique_columns,
            is_primary_key: false,
            placement: ConstraintPlacement::Table,
            conflict_clause: *conflict_clause,
            constraint_name: constraint.name.as_ref().map(|n| n.as_str().to_owned()),
        })
    }

    /// Whether `other` has the same columns as this set, in the same order.
    /// `rules` compare the column names. This function does not compare the
    /// sort orders. A table keeps only the first of two such sets.
    pub(crate) fn has_same_columns(&self, other: &UniqueSet, rules: &dyn IdentRules) -> bool {
        self.columns.len() == other.columns.len()
            && self
                .columns
                .iter()
                .zip(&other.columns)
                .all(|(a, b)| ident::same(rules, &a.name, &b.name))
    }
}

impl ForeignKey {
    /// Builds the foreign key of a column constraint such as
    /// `c REFERENCES parent(p) ON DELETE CASCADE`. Used by CREATE TABLE,
    /// ADD COLUMN and ALTER COLUMN.
    fn from_column_constraint(
        child_column: &str,
        constraint: &ast::NamedColumnConstraint,
        decl_order: usize,
        supports_namespaces: bool,
        rules: &'static dyn IdentRules,
        column_count_check: ForeignKeyColumnCountCheck,
    ) -> Result<Self> {
        let ast::ColumnConstraint::ForeignKey {
            clause,
            defer_clause,
        } = &constraint.constraint
        else {
            unreachable!("from_column_constraint called with a constraint that is not REFERENCES");
        };
        if column_count_check == ForeignKeyColumnCountCheck::WhenParsed && clause.columns.len() > 1
        {
            crate::bail_parse_error!(
                "foreign key on {} should reference only one column of table {}",
                child_column,
                clause.tbl_name.as_str()
            );
        }
        Self::from_references(
            constraint.name.as_ref(),
            Box::from([child_column.to_string()]),
            clause,
            defer_clause.as_ref(),
            decl_order,
            ConstraintPlacement::Column,
            supports_namespaces,
            rules,
        )
    }

    /// Builds the foreign key of `constraint`, a table constraint such as
    /// `FOREIGN KEY (a) REFERENCES parent(p)`. `tbl_name` is the name of the
    /// table of the constraint.
    pub(crate) fn from_table_constraint(
        tbl_name: &str,
        constraint: &ast::NamedTableConstraint,
        decl_order: usize,
        supports_namespaces: bool,
        rules: &'static dyn IdentRules,
        column_count_check: ForeignKeyColumnCountCheck,
    ) -> Result<Self> {
        let ast::TableConstraint::ForeignKey {
            columns,
            clause,
            defer_clause,
        } = &constraint.constraint
        else {
            unreachable!("from_table_constraint called with a constraint that is not FOREIGN KEY");
        };
        // A REFERENCES clause without columns refers to the primary key of the
        // parent table. This function does not know the columns of that key.
        if column_count_check == ForeignKeyColumnCountCheck::WhenParsed
            && !clause.columns.is_empty()
            && columns.len() != clause.columns.len()
        {
            crate::bail_parse_error!(
                "foreign key on \"{}\" has {} child column(s) but {} parent column(s)",
                tbl_name,
                columns.len(),
                clause.columns.len()
            );
        }
        Self::from_references(
            constraint.name.as_ref(),
            // As in SQLite, the names keep the spelling of the FOREIGN
            // KEY clause, which the stored SQL and errors show.
            columns
                .iter()
                .map(|ic| ic.col_name.as_str().to_owned())
                .try_collect()?,
            clause,
            defer_clause.as_ref(),
            decl_order,
            ConstraintPlacement::Table,
            supports_namespaces,
            rules,
        )
    }

    /// Builds the foreign key from `child_columns` to the parent that
    /// `clause` names.
    #[expect(clippy::too_many_arguments)]
    #[turso_macros::spec(requires: !child_columns.is_empty())]
    fn from_references(
        constraint_name: Option<&ast::Name>,
        child_columns: Box<[String]>,
        clause: &ast::ForeignKeyClause,
        defer_clause: Option<&ast::DeferSubclause>,
        decl_order: usize,
        placement: ConstraintPlacement,
        supports_namespaces: bool,
        rules: &'static dyn IdentRules,
    ) -> Result<Self> {
        let mangled_parent_table = normalize_ident(rules, clause.tbl_name.as_str());
        let (parent_namespace, _) = demangle_name(supports_namespaces, &mangled_parent_table);
        let find_action = |on_delete: bool| {
            clause
                .args
                .iter()
                .find_map(|arg| match arg {
                    ast::RefArg::OnDelete(act) if on_delete => Some(*act),
                    ast::RefArg::OnUpdate(act) if !on_delete => Some(*act),
                    _ => None,
                })
                .unwrap_or(RefAct::NoAction)
        };
        Ok(ForeignKey {
            constraint_name: constraint_name.map(|n| n.as_str().to_owned()),
            // The foreign key keeps the name of the parent table as the
            // REFERENCES clause wrote it, as in SQLite.
            parent_table: Ident::with_rules(
                demangle_name(supports_namespaces, clause.tbl_name.as_str())
                    .1
                    .to_string(),
                rules,
            ),
            parent_namespace,
            parent_columns: clause
                .columns
                .iter()
                .map(|c| normalize_ident(rules, c.col_name.as_str()))
                .try_collect()?,
            on_delete: find_action(true),
            on_update: find_action(false),
            child_columns,
            deferred: defer_clause.is_some_and(|d| {
                d.deferrable && matches!(d.init_deferred, Some(InitDeferredPred::InitiallyDeferred))
            }),
            decl_order,
            placement,
        })
    }

    pub(crate) fn child_key_assigned(&self, child: &BTreeTable, updated_cols: &ColumnMask) -> bool {
        self.child_columns.iter().any(|cname| {
            child
                .get_column(cname)
                .is_some_and(|(pos, _)| updated_cols.get(pos))
        })
    }
}

/// What is wrong with the table or columns that a foreign key references.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForeignKeyTargetProblem<'a> {
    /// No relation of any kind has the referenced name.
    MissingRelation { relation: &'a str },
    /// The referenced relation is a view, a materialized view or a sequence.
    ViewOrSequence { relation: &'a str },
    /// The referenced relation is an index.
    Index { index: &'a str },
    /// The referenced table is a virtual table, or a stored table read
    /// through a virtual table overlay, so it has no plain B-tree to find
    /// parent rows in.
    VirtualTable { table: &'a str },
    /// The foreign key names no referenced columns, and the referenced
    /// table has no primary key.
    NoPrimaryKey { table: &'a str },
    /// A referenced column does not exist.
    MissingColumn { column: &'a str },
    /// The foreign key names a referenced column more than once.
    RepeatedColumn,
    /// The foreign key has a different number of columns than it references.
    ColumnCountMismatch,
    /// No primary key, unique constraint or unique index of the referenced
    /// table has exactly the referenced columns. The table may have other
    /// unique keys.
    NoMatchingUniqueKey { table: &'a str },
    /// A unique key of the referenced table has the referenced columns, but
    /// only in another order, which foreign key enforcement cannot use.
    ColumnsInOtherOrder { table: &'a str },
}

/// A single resolved foreign key where `parent_table == target`.
///
/// Child column names live in `fk.child_columns` — not duplicated here.
#[derive(Clone, Debug)]
pub struct ResolvedFkRef {
    /// The namespace of the child table.
    pub child_namespace: NamespaceId,
    /// Child table that owns the FK.
    pub child_table: Arc<BTreeTable>,
    /// The table that `fk.parent_table` names, as resolved.
    pub(crate) parent_table: Arc<BTreeTable>,
    /// The FK as declared on the child table.
    pub fk: Arc<ForeignKey>,

    /// Resolved parent columns: either `fk.parent_columns` or, when that is
    /// empty, the parent table's PRIMARY KEY columns. Always non-empty.
    pub parent_cols: Box<[String]>,
    /// The key columns, in the order of `fk.child_columns`, and how the
    /// values of each compare.
    pub columns: BoxedSlice<ForeignKeyColumn>,

    /// If the parent key is rowid or a rowid-alias (single-column only)
    pub parent_uses_rowid: bool,
    /// For non-rowid parents: the UNIQUE index that enforces the parent key.
    /// (None when `parent_uses_rowid == true`.)
    pub(crate) parent_unique_index: Option<Arc<Index>>,
}

#[derive(Debug)]
pub struct FkCheckItem {
    pub(crate) fkid: usize,
    pub(crate) parent_table: String,
    pub(crate) child_pos: BoxedSlice<usize>,
    pub parent: FkCheckParent,
}

#[derive(Debug)]
pub enum FkCheckParent {
    Missing,
    Rowid {
        parent_tbl: Arc<BTreeTable>,
        /// The key column.
        columns: BoxedSlice<ForeignKeyColumn>,
    },
    Index {
        parent_tbl: Arc<BTreeTable>,
        index: Arc<Index>,
        /// The key columns, in the order of the child key columns.
        columns: BoxedSlice<ForeignKeyColumn>,
    },
}

impl ResolvedFkRef {
    /// Whether this foreign key's child table is the same table as its parent.
    pub(crate) fn is_self_referencing(&self) -> bool {
        self.child_namespace == self.fk.parent_namespace
            && self.child_table.name.is(self.fk.parent_table.as_str())
    }

    /// The parent key: the parent key column of each key column, in order.
    pub(crate) fn parent_key(&self) -> impl ExactSizeIterator<Item = &ParentKeyColumn> {
        self.columns.iter().map(|column| &column.parent)
    }

    /// Whether a search of child rows converts the parent key to the stored
    /// form of the child key columns (see
    /// [ForeignKeyColumn::key_to_child_form]).
    pub(crate) fn converts_key_to_child_form(&self) -> bool {
        self.columns
            .iter()
            .any(|column| column.key_to_child_form().is_some())
    }

    /// Returns if any referenced parent column can change when these column positions are updated.
    pub(crate) fn parent_key_may_change(
        &self,
        updated_parent_positions: &ColumnMask,
        parent_tbl: &BTreeTable,
    ) -> Result<bool> {
        if self.parent_uses_rowid {
            return Ok(self.parent_key_may_change_with_affected_columns(
                updated_parent_positions,
                updated_parent_positions,
                parent_tbl,
            ));
        }
        let affected_parent_positions =
            parent_tbl.columns_affected_by_update(updated_parent_positions)?;
        Ok(self.parent_key_may_change_with_affected_columns(
            updated_parent_positions,
            &affected_parent_positions,
            parent_tbl,
        ))
    }

    pub(crate) fn parent_key_may_change_with_affected_columns(
        &self,
        updated_parent_positions: &ColumnMask,
        affected_parent_positions: &ColumnMask,
        parent_tbl: &BTreeTable,
    ) -> bool {
        if self.parent_uses_rowid {
            // parent rowid changes if the parent's rowid or alias is updated
            if let Some((idx, _)) = parent_tbl
                .columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.is_rowid_alias())
            {
                return updated_parent_positions.get(idx);
            }
            // Without a rowid alias, a direct rowid update is represented separately with ROWID_SENTINEL
            return true;
        }

        self.columns
            .iter()
            .any(|column| affected_parent_positions.get(column.parent.pos))
    }

    /// Returns if any child column of this FK is in `updated_child_positions`
    pub fn child_key_changed(
        &self,
        updated_child_positions: &ColumnMask,
        child_tbl: &BTreeTable,
    ) -> bool {
        if self
            .columns
            .iter()
            .any(|column| updated_child_positions.get(column.child_pos))
        {
            return true;
        }
        // special case: if FK uses a rowid alias on child, and rowid changed
        if self.fk.child_columns.len() == 1 {
            let (i, col) = child_tbl.get_column(&self.fk.child_columns[0]).unwrap();
            if col.is_rowid_alias() && updated_child_positions.get(i) {
                return true;
            }
        }
        false
    }
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty_str: String,
    /// The type name as written in the CREATE TABLE statement, when it is not
    /// the same as `ty_str`, which has its quotes removed and may not be
    /// valid SQL, e.g. `[x] INT` has the declared type `x] IN`. A boxed `str`,
    /// as `ty_params` is a boxed slice, because the column does not change
    /// them, and each column of each table of each schema keeps them.
    written_ty_str: Option<Box<str>>,
    pub ty_params: Box<[Box<Expr>]>,
    /// The DEFAULT as written. [Column::bound_default] has it bound.
    pub default: Option<Box<Expr>>,
    /// The DEFAULT bound by [Schema::bind_schema_expressions] or by the
    /// statement that creates the column. None until then, and for a column
    /// with no DEFAULT.
    default_bound: Bound<Box<Expr>>,
    generated_type: GeneratedType,
    generated_always: bool,
    pub identity: Option<ast::IdentityKind>,
    info: ColumnInfo,
    /// The declared collation, or for a column of a subquery, view or CTE the
    /// collation of its expression. None means BINARY. Kept apart from
    /// `info` because a custom collation does not fit in its bits.
    collation: Option<TextCollation>,
    /// The order of the column's type, when it has one (numeric, arrays).
    /// Keys on the column use it instead of `collation`. Set from the schema's
    /// types by `BTreeTable::resolve_custom_types`, never stored in the SQL.
    type_ordering: Option<TypeOrdering>,
    /// The affinity of the values a custom-type column reads as, which
    /// comparisons use. `affinity()` is that of the stored form. None for a
    /// column without a custom type or array type, which compares by `affinity()`.
    value_affinity: Option<Affinity>,
    explicit_notnull: bool,
    /// ON CONFLICT clause for NOT NULL constraint on this column.
    pub notnull_conflict_clause: Option<ResolveType>,
    /// The column's type and collation in a typed dialect. None in SQLite, and for a column
    /// that the typer cannot type, such as a column of a SQLite virtual table.
    value_type: Option<ast::ValueType>,
}

/// The typer, search path and role that resolve a declared column type such as `varchar(10)`.
#[derive(Clone, Copy)]
pub struct ColumnTyping<'a> {
    /// None in SQLite.
    pub typer: Option<&'a dyn crate::dialect::DialectTyper>,
    pub search_order: &'a [NamespaceRef],
    /// The role that needs USAGE on the schema of a qualified type, such as `app` in `app.mood`.
    pub usage_role: &'a crate::UsageRole,
}

/// Whether a single-column PRIMARY KEY is the row id. The typer decides for a typed column,
/// and `can_be_rowid_alias` decides for the others.
fn primary_key_is_row_id(
    can_be_rowid_alias: bool,
    value_type: Option<ast::ValueType>,
    typer: Option<&dyn crate::dialect::DialectTyper>,
) -> Result<bool> {
    match value_type {
        Some(value_type) => typer
            .expect("a typed column has a typer")
            .primary_key_is_row_id(value_type),
        None => Ok(can_be_rowid_alias),
    }
}

/// Returns the dialect type of a declared column, or None in SQLite.
fn declared_value_type(
    column: &str,
    col_type: Option<&ast::Type>,
    constraints: &[ast::NamedColumnConstraint],
    in_strict_table: bool,
    typing: ColumnTyping<'_>,
) -> Result<Option<ast::ValueType>> {
    let Some(typer) = typing.typer else {
        return Ok(None);
    };
    // STRICT tables are a SQLite feature. Typed dialects cannot have STRICT tables.
    if in_strict_table {
        return Err(LimboError::NotSupported(
            "a STRICT table with typed columns".to_string(),
        ));
    }
    let Some(col_type) = col_type else {
        bail_parse_error!("column \"{column}\" has no type");
    };
    let collation = constraints
        .iter()
        .find_map(|constraint| match &constraint.constraint {
            ast::ColumnConstraint::Collate { collation_name } => Some(collation_name),
            _ => None,
        });
    typer
        .type_of_declaration(col_type, collation, typing.search_order, typing.usage_role)
        .map(Some)
}

#[derive(Default)]
pub struct ColDef {
    pub(crate) notnull_conflict_clause: Option<ResolveType>,
    pub flags: ColDefFlags,
}

bitflags! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct ColDefFlags: u8 {
        const InStrictTable = 1 << 0;
        const PrimaryKey = 1 << 1;
        const RowIdAlias = 1 << 2;
        const NotNull = 1 << 3;
        const ExplicitNotNull = 1 << 4;
        const Unique = 1 << 5;
        const Hidden = 1 << 6;
    }
}

bitflags! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct FromDefinitionFlags: u8 {
        const InStrictTable = 1 << 0;
    }
}

impl FromDefinitionFlags {
    #[inline]
    pub const fn with(self, flags: Self, enabled: bool) -> Self {
        if enabled {
            self.union(flags)
        } else {
            self.difference(flags)
        }
    }
}

impl ColDefFlags {
    #[inline]
    const fn from_def_flags(flags: &FromDefinitionFlags) -> Self {
        Self::from_bits_truncate(flags.bits())
    }

    #[inline]
    pub const fn with(self, flags: Self, enabled: bool) -> Self {
        if enabled {
            self.union(flags)
        } else {
            self.difference(flags)
        }
    }
}

#[derive(Debug, Clone)]
pub enum GeneratedType {
    /// `expr` is the expression as the column definition writes it, and
    /// `bound` is `expr` bound to [ast::TableInternalId::SELF_TABLE] by
    /// [Schema::bind_schema_expressions].
    Virtual {
        expr: Box<Expr>,
        bound: Bound<Box<Expr>>,
    },
    /// Stored generated column: computed at write time and persisted on disk.
    Stored {
        expr: Box<Expr>,
        bound: Bound<Box<Expr>>,
    },
    NotGenerated,
}

impl GeneratedType {
    fn new(expr: Box<Expr>, stored: bool) -> Self {
        if stored {
            GeneratedType::Stored { expr, bound: None }
        } else {
            GeneratedType::Virtual { expr, bound: None }
        }
    }
}

impl Column {
    #[inline]
    pub fn affinity(&self) -> Affinity {
        self.info.affinity()
    }

    pub(crate) fn new_default_text(
        name: String,
        ty_str: String,
        default: Option<Box<Expr>>,
    ) -> Self {
        Self::new(
            name,
            ty_str,
            default,
            None,
            Type::Text,
            None,
            Default::default(),
        )
    }
    pub(crate) fn new_default_integer(
        name: String,
        ty_str: String,
        default: Option<Box<Expr>>,
    ) -> Self {
        Self::new(
            name,
            ty_str,
            default,
            None,
            Type::Integer,
            None,
            Default::default(),
        )
    }
    #[inline]
    pub fn new(
        name: String,
        ty_str: String,
        default: Option<Box<Expr>>,
        generated: Option<GeneratedType>,
        ty: Type,
        col: Option<TextCollation>,
        coldef: ColDef,
    ) -> Self {
        let generated_type = generated.unwrap_or(GeneratedType::NotGenerated);
        let mut info = ColumnInfo::new(NewColumnInfoParams {
            ty,
            coldef: &coldef,
        });
        if coldef.flags.contains(ColDefFlags::InStrictTable) && ty_str.eq_ignore_ascii_case("ANY") {
            info.override_affinity(Affinity::Blob);
        } else {
            info.override_affinity(Affinity::affinity(&ty_str));
        }

        Self {
            name,
            ty_str,
            written_ty_str: None,
            ty_params: Box::default(),
            default,
            default_bound: None,
            generated_type,
            generated_always: false,
            identity: None,
            info,
            collation: col,
            type_ordering: None,
            value_affinity: None,
            explicit_notnull: coldef.flags.contains(ColDefFlags::ExplicitNotNull),
            notnull_conflict_clause: coldef.notnull_conflict_clause,
            value_type: None,
        }
    }

    /// The column's type and collation in a typed dialect.
    pub fn value_type(&self) -> Option<ast::ValueType> {
        self.value_type
    }

    /// Sets the column's dialect type. The column then has no affinity.
    pub(crate) fn set_value_type(&mut self, value_type: ast::ValueType) {
        self.value_type = Some(value_type);
        self.override_affinity(Affinity::Blob);
    }

    /// Builds the column that `value` defines.
    /// - `can_be_rowid_alias`: true when the declared type of an untyped column lets it be a
    ///   rowid alias, as `INTEGER PRIMARY KEY` is in SQLite.
    pub fn from_definition(
        value: &ColumnDefinition,
        flags: FromDefinitionFlags,
        can_be_rowid_alias: bool,
        typing: ColumnTyping<'_>,
    ) -> Result<Self> {
        let name = value.col_name.as_str();

        let mut default = None;
        let mut generated: Option<Box<Expr>> = None;
        let mut generated_stored = false;
        let mut coldef = ColDef {
            flags: ColDefFlags::from_def_flags(&flags),
            ..Default::default()
        };
        let mut primary_key_order = SortOrder::Asc;
        let mut collation = None;
        // Type the column first. The constraint loop skips COLLATE for a typed column.
        let value_type = declared_value_type(
            name,
            value.col_type.as_ref(),
            &value.constraints,
            flags.contains(FromDefinitionFlags::InStrictTable),
            typing,
        )?;

        for ast::NamedColumnConstraint { constraint, .. } in &value.constraints {
            match constraint {
                ast::ColumnConstraint::PrimaryKey { order, .. } => {
                    coldef.flags.insert(ColDefFlags::PrimaryKey);
                    primary_key_order = order.unwrap_or(SortOrder::Asc);
                }
                ast::ColumnConstraint::NotNull {
                    nullable,
                    conflict_clause,
                    ..
                } => {
                    coldef.flags.set(
                        ColDefFlags::NotNull | ColDefFlags::ExplicitNotNull,
                        !nullable,
                    );
                    coldef.notnull_conflict_clause = *conflict_clause;
                }
                ast::ColumnConstraint::Unique(..) => coldef.flags.insert(ColDefFlags::Unique),
                ast::ColumnConstraint::Default(expr) => {
                    default.replace(
                        translate_ident_to_string_literal(expr).unwrap_or_else(|| expr.clone()),
                    );
                }
                // The typer already read the collation, as in create_table.
                ast::ColumnConstraint::Collate { .. } if value_type.is_some() => {}
                ast::ColumnConstraint::Collate { collation_name } => {
                    let collation_seq = TextCollation::new(collation_name.as_str())?;
                    if collation_seq.is_custom() {
                        crate::bail_parse_error!(
                            "custom collations are not supported in schema definitions"
                        );
                    }
                    collation.replace(collation_seq);
                }
                ast::ColumnConstraint::Generated { expr, typ, .. } => {
                    generated = Some(expr.clone());
                    generated_stored = typ
                        .as_ref()
                        .is_some_and(|t| matches!(t, ast::GeneratedColumnType::Stored));
                }
                _ => {}
            };
        }

        let ty_str = value
            .col_type
            .as_ref()
            .map(|t| column_declared_type(&t.name))
            .unwrap_or_default();

        let ty = match value.col_type {
            Some(_) => type_from_name(&ty_str).0,
            None => Type::Null,
        };

        let ty_params: std::vec::Vec<Box<crate::ast::Expr>> = match &value.col_type {
            Some(ast::Type {
                size: Some(ast::TypeSize::MaxSize(ref expr)),
                ..
            }) => std::vec![expr.clone()],
            Some(ast::Type {
                size: Some(ast::TypeSize::TypeSize(ref e1, ref e2)),
                ..
            }) => std::vec![e1.clone(), e2.clone()],
            _ => std::vec::Vec::new(),
        };

        coldef
            .flags
            .set(ColDefFlags::Hidden, ty_str.contains("HIDDEN"));
        coldef.flags.set(
            ColDefFlags::RowIdAlias,
            coldef.flags.contains(ColDefFlags::PrimaryKey)
                && primary_key_order != SortOrder::Desc
                && primary_key_is_row_id(can_be_rowid_alias, value_type, typing.typer)?,
        );

        let gen_type = generated.map(|expr| GeneratedType::new(expr, generated_stored));
        let mut col = Column::new(
            name.to_string(),
            ty_str,
            default,
            gen_type,
            ty,
            collation,
            coldef,
        );
        col.generated_always = value.constraints.iter().any(|c| {
            matches!(
                c.constraint,
                ast::ColumnConstraint::Generated {
                    generated_always: true,
                    ..
                }
            )
        });
        col.identity = value.identity_kind();
        col.ty_params = ty_params.into_boxed_slice();
        if let Some(t) = value.col_type.as_ref() {
            col.apply_written_type(t);
        }
        if let Some(value_type) = value_type {
            col.set_value_type(value_type);
        }
        Ok(col)
    }

    fn apply_written_type(&mut self, written: &ast::Type) {
        if written.name != self.ty_str {
            self.written_ty_str = Some(written.name.as_str().into());
        }
        if self.ty_str.is_empty() {
            self.override_affinity(Affinity::Numeric);
        }
        if written.is_array() {
            self.set_array_dimensions(written.array_dimensions);
        }
    }

    /// The collation from the column's COLLATE clause, or for a column of a
    /// subquery, view or CTE the collation of its expression by SQLite's
    /// rules. None means BINARY. It applies to text only: comparisons use
    /// [Self::collation], which gives the order of the column's type instead
    /// when the type has one.
    #[inline]
    pub fn text_collation(&self) -> Option<TextCollation> {
        self.collation
    }

    #[inline]
    pub fn explicit_notnull(&self) -> bool {
        self.explicit_notnull
    }

    /// Returns an error if this column is a generated column.
    /// `verb_phrase` should describe the operation, e.g. "INSERT into" or "UPDATE".
    pub fn ensure_not_generated(&self, verb_phrase: &str, col_name: &str) -> Result<()> {
        if !matches!(self.generated_type, GeneratedType::NotGenerated) {
            bail_parse_error!("cannot {} generated column \"{}\"", verb_phrase, col_name);
        }
        Ok(())
    }

    /// Returns an error if this is a `GENERATED ALWAYS AS IDENTITY` column.
    pub(crate) fn ensure_insert_value_allowed(&self) -> Result<()> {
        if self.identity == Some(ast::IdentityKind::Always) {
            bail_parse_error!(
                "cannot insert a non-DEFAULT value into column \"{}\"",
                self.name.as_str()
            );
        }
        Ok(())
    }

    /// Returns an error if an UPDATE sets this identity column to anything but DEFAULT.
    pub(crate) fn ensure_update_value_allowed(
        &self,
        value: &ast::Expr,
        col_name: &str,
    ) -> Result<()> {
        if self.identity == Some(ast::IdentityKind::Always) && !matches!(value, ast::Expr::Default)
        {
            bail_parse_error!("column \"{}\" can only be updated to DEFAULT", col_name);
        }
        Ok(())
    }

    #[inline]
    pub fn generated_type(&self) -> &GeneratedType {
        &self.generated_type
    }

    #[inline]
    pub fn is_generated(&self) -> bool {
        !matches!(self.generated_type, GeneratedType::NotGenerated)
    }

    #[inline]
    pub(crate) fn is_virtual_generated(&self) -> bool {
        matches!(self.generated_type, GeneratedType::Virtual { .. })
    }

    #[inline]
    pub fn is_stored_generated(&self) -> bool {
        matches!(self.generated_type, GeneratedType::Stored { .. })
    }

    /// The generation expression as the column definition writes it.
    #[inline]
    pub(crate) fn generated_expr(&self) -> Option<&Expr> {
        match &self.generated_type {
            GeneratedType::Virtual { expr, .. } | GeneratedType::Stored { expr, .. } => {
                Some(expr.as_ref())
            }
            GeneratedType::NotGenerated => None,
        }
    }

    #[inline]
    pub(crate) fn generated_expr_mut(&mut self) -> Option<&mut Expr> {
        match &mut self.generated_type {
            GeneratedType::Virtual { expr, .. } | GeneratedType::Stored { expr, .. } => {
                Some(expr.as_mut())
            }
            GeneratedType::NotGenerated => None,
        }
    }

    /// Binds [Column::default] for a statement that makes the column, as ALTER
    /// TABLE ADD COLUMN does. The statement checks the default as an
    /// expression of its own, so a call of a function that does not exist is
    /// an error. The column keeps the default as the stored schema binds it:
    /// a call of an SQL function stays a call, so a later definition of the
    /// function applies, as it does when the schema is read again.
    pub(crate) fn bind_default(
        &mut self,
        resolver: &crate::translate::emitter::Resolver,
    ) -> Result<()> {
        if let Some(default) = self.default.as_deref() {
            let mut checked = default.clone();
            crate::translate::expr::bind_column_default(
                &mut checked,
                crate::translate::expr::DefaultBind::Definition,
                self,
                resolver,
            )?;
            let mut default = default.clone();
            crate::translate::expr::bind_column_default(
                &mut default,
                crate::translate::expr::DefaultBind::Stored,
                self,
                resolver,
            )?;
            self.default_bound = Some(Box::new(default));
        }
        Ok(())
    }

    /// The DEFAULT as a statement translates it: bound when the dialect binds
    /// stored expressions at create, else as written.
    pub(crate) fn bound_default(&self) -> Option<&Expr> {
        self.default_bound.as_deref().or(self.default.as_deref())
    }

    /// The generation expression bound by [Schema::bind_schema_expressions].
    /// Each generated column that a statement can see is bound.
    pub(crate) fn bound_generated_expr(&self) -> Option<&Expr> {
        match &self.generated_type {
            GeneratedType::Virtual { bound: b, .. } | GeneratedType::Stored { bound: b, .. } => {
                Some(bound(b).as_ref())
            }
            GeneratedType::NotGenerated => None,
        }
    }

    #[inline]
    pub(crate) fn override_affinity(&mut self, affinity: Affinity) {
        self.info.override_affinity(affinity)
    }
    #[inline]
    pub fn ty(&self) -> Type {
        self.info.ty()
    }
    /// The declared type with its parameters, as `PRAGMA table_info` shows it,
    /// e.g. `VARCHAR(40)`. Empty for a column declared without a type.
    pub(crate) fn declared_type(&self) -> String {
        let written_type = self.written_ty_str.as_deref().unwrap_or(&self.ty_str);
        // SQLite keeps the type names that STRICT tables accept in upper case.
        if self.ty_params.is_empty() && is_builtin_strict_type(written_type) {
            return self.ty_str.to_ascii_uppercase();
        }
        let mut declared_type = self.ty_str.clone();
        if !self.ty_params.is_empty()
            && !matches!(
                written_type.as_bytes().first(),
                Some(b'"' | b'\'' | b'`' | b'[')
            )
        {
            declared_type.push('(');
            for (i, param) in self.ty_params.iter().enumerate() {
                if i > 0 {
                    declared_type.push(',');
                }
                match param.as_ref() {
                    Expr::Unary(ast::UnaryOperator::Negative, inner) => {
                        declared_type.push('-');
                        declared_type.push_str(&inner.to_string());
                    }
                    Expr::Unary(ast::UnaryOperator::Positive, inner) => {
                        declared_type.push('+');
                        declared_type.push_str(&inner.to_string());
                    }
                    _ => declared_type.push_str(&param.to_string()),
                }
            }
            declared_type.push(')');
        }
        declared_type
    }
    #[inline]
    fn set_ty(&mut self, ty: Type) {
        self.info.set_ty(ty)
    }
    /// How values of the column compare in keys: the order of its type when
    /// it has one, otherwise the declared collation, BINARY when none.
    #[inline]
    pub fn collation(&self) -> CollationSeq {
        turso_assert!(
            self.value_type.is_none(),
            "use Column::key_collation for a typed column's order"
        );
        match self.type_ordering.clone() {
            Some(ordering) => CollationSeq::Type(ordering),
            None => CollationSeq::Text(self.collation.unwrap_or(TextCollation::Binary)),
        }
    }
    /// [Self::collation] for an index or sort key. A typed column compares in its type's order
    /// from `typer`. Fails when the type has no order, such as xml.
    pub(crate) fn key_collation(
        &self,
        typer: Option<&dyn crate::dialect::DialectTyper>,
        need: crate::dialect::KeyRequirement,
    ) -> Result<CollationSeq> {
        match self.value_type {
            Some(ty) => crate::translate::collate::dialect_key_collation(
                typer.expect("a typed column has a typer"),
                ty,
                need,
            ),
            None => Ok(self.collation()),
        }
    }
    #[inline]
    pub(crate) fn type_ordering(&self) -> Option<TypeOrdering> {
        self.type_ordering.clone()
    }
    /// Whether an index on this column is ordered differently from how its
    /// values compare. A custom type without an ordering is indexed by its
    /// stored form, which does not sort like the values the column reads as,
    /// so such an index can serve `=` but not a range or ORDER BY. An array
    /// holds the values of its elements and is indexed by their stored forms,
    /// so it follows its element type.
    pub(crate) fn index_order_differs_from_value_order(
        &self,
        schema: &Schema,
        is_strict: bool,
    ) -> bool {
        let ordering = if self.is_array() {
            match schema.resolve_type(&self.ty_str, is_strict) {
                Ok(resolved) => resolved.and_then(|resolved| resolved.ordering()),
                // Resolving fails only for a circular type chain or when out of
                // memory. Answer "differs", so the index serves only `=`.
                Err(_) => return true,
            }
        } else {
            self.type_ordering.clone()
        };
        ordering.is_none()
            && schema
                .get_type_def(&self.ty_str, is_strict)
                .is_some_and(|type_def| !matches!(type_def.order, crate::types::Order::Stored))
    }
    /// Fill in what a column of a STRICT table gets from its custom type: the
    /// type, affinity and key order of the type it is stored as. Every path
    /// that adds a column to a STRICT table calls this, so a column added by
    /// ALTER TABLE matches the same column read back from the schema.
    pub(crate) fn resolve_custom_type(&mut self, schema: &Schema) -> Result<()> {
        if self.value_type.is_some() {
            // The typer converts and compares the values of a typed column.
            self.value_affinity = None;
            return Ok(());
        }
        if self.is_array() {
            // Arrays are stored as record-format blobs regardless of element type.
            self.set_ty(Type::Blob);
            self.override_affinity(Affinity::Blob);
            self.value_affinity = Some(Affinity::Blob);
            self.type_ordering = crate::translate::expr::expr_type::type_ordering(
                &crate::translate::expr::expr_type::column_type(self, true, schema),
                schema,
            );
            return Ok(());
        }
        match schema.resolve_type_unchecked(&self.ty_str)? {
            Some(resolved) => {
                let (base_ty, _) = type_from_name(&resolved.primitive);
                self.set_ty(base_ty);
                // A type stores the value that it gives. Affinity is for a
                // column that has no such type.
                self.override_affinity(Affinity::Blob);
                self.type_ordering = resolved.ordering();
                self.value_affinity = Some(resolved.comparison_affinity());
            }
            None => self.value_affinity = None,
        }
        Ok(())
    }
    /// The affinity comparisons with the column's values use: that of the
    /// values a custom type reads as. A column without a custom type compares
    /// by its own affinity, as in SQLite.
    #[inline]
    pub(crate) fn comparison_affinity(&self) -> Affinity {
        match self.value_affinity {
            Some(affinity) => affinity,
            // #11380: also reached by a column whose custom type was never
            // resolved, which this can't tell from a column without one.
            None => self.affinity(),
        }
    }
    /// Set the key order of a derived table's column, which takes it from the
    /// type of the expression the column comes from.
    #[inline]
    pub(crate) fn set_type_ordering(&mut self, ordering: Option<TypeOrdering>) {
        self.type_ordering = ordering;
    }
    #[inline]
    pub(crate) fn set_collation(&mut self, c: Option<TextCollation>) {
        self.collation = c;
    }
    #[inline]
    pub fn primary_key(&self) -> bool {
        self.info.primary_key()
    }
    #[inline]
    pub fn is_rowid_alias(&self) -> bool {
        self.info.is_rowid_alias()
    }
    #[inline]
    pub fn notnull(&self) -> bool {
        self.info.notnull() || self.is_rowid_alias()
    }
    #[inline]
    pub fn set_notnull(&mut self, v: bool) {
        self.info.set_notnull(v)
    }
    #[inline]
    pub fn unique(&self) -> bool {
        self.info.unique()
    }
    #[inline]
    pub fn hidden(&self) -> bool {
        self.info.hidden()
    }
    #[inline]
    fn set_primary_key(&mut self, v: bool) {
        self.info.set_primary_key(v)
    }
    #[inline]
    pub fn set_rowid_alias(&mut self, v: bool) {
        self.info.set_rowid_alias(v)
    }
    #[inline]
    pub fn set_unique(&mut self, v: bool) {
        self.info.set_unique(v)
    }
    #[inline]
    pub fn set_hidden(&mut self, v: bool) {
        self.info.set_hidden(v)
    }
    /// Whether the column stores core's own array format (a record blob from ArrayEncode).
    /// False for a typed column: its dialect type says whether it is an array.
    /// For the `[]` of the declared type, use [Self::array_dimensions].
    #[inline]
    pub fn is_array(&self) -> bool {
        self.info.is_array() && self.value_type.is_none()
    }
    /// The number of `[]` in the declared type: 0 for a scalar, 2 for `int[][]`.
    #[inline]
    pub fn array_dimensions(&self) -> u32 {
        self.info.array_dimensions()
    }
    #[inline]
    pub(crate) fn set_array_dimensions(&mut self, dims: u32) {
        self.info.set_array_dimensions(dims)
    }
    /// The type of a STRICT column declared INTEGER, INT, REAL, TEXT, BLOB or
    /// ANY. Callers handle arrays and custom types before asking.
    pub(crate) fn strict_type(&self, table_name: &Ident) -> Result<StrictType> {
        StrictType::named(&self.ty_str).ok_or_else(|| {
            LimboError::InternalError(format!(
                "STRICT column {}.{} has type {}, which is not INTEGER, REAL, TEXT, BLOB or ANY",
                table_name.key(),
                self.name.as_str(),
                self.ty_str
            ))
        })
    }
    /// Whether both columns declare the same type: name, type parameters
    /// (`varchar(10)` is not `varchar(3)`) and array dimensions.
    pub(crate) fn has_same_declared_type(&self, other: &Column) -> bool {
        self.ty_str.eq_ignore_ascii_case(&other.ty_str)
            && self.ty_params == other.ty_params
            && self.array_dimensions() == other.array_dimensions()
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Type {
    Null = 0,
    Text = 1,
    Numeric = 2,
    Integer = 3,
    Real = 4,
    Blob = 5,
}

impl Type {
    #[inline]
    const fn from_bits(bits: u8) -> Self {
        match bits {
            0 => Type::Null,
            1 => Type::Text,
            2 => Type::Numeric,
            3 => Type::Integer,
            4 => Type::Real,
            5 => Type::Blob,
            _ => Type::Null,
        }
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Null => "",
            Self::Text => "TEXT",
            Self::Numeric => "NUMERIC",
            Self::Integer => "INTEGER",
            Self::Real => "REAL",
            Self::Blob => "BLOB",
        };
        write!(f, "{s}")
    }
}

/// The `sqlite_schema` table and its name. The table holds no state of a
/// database: its root page is page 1 in every database. Thus every schema
/// shares it, and a schema change that alters it copies it first, with
/// `Arc::make_mut`.
fn shared_schema_table() -> Result<&'static (Arc<str>, Arc<Table>)> {
    static TABLE: OnceLock<(Arc<str>, Arc<Table>)> = OnceLock::new();
    if let Some(table) = TABLE.get() {
        return Ok(table);
    }
    #[allow(clippy::arc_with_non_send_sync)]
    let table = (
        Arc::from(SCHEMA_TABLE_NAME),
        Arc::new(Table::BTree(sqlite_schema_table()?.into())),
    );
    // Threads that race here build the same table. The first one wins.
    Ok(TABLE.get_or_init(|| table))
}

fn sqlite_schema_table() -> Result<BTreeTable> {
    let columns = try_vec![
        Column::new_default_text("type".to_string(), "TEXT".to_string(), None),
        Column::new_default_text("name".to_string(), "TEXT".to_string(), None),
        Column::new_default_text("tbl_name".to_string(), "TEXT".to_string(), None),
        Column::new_default_integer("rootpage".to_string(), "INT".to_string(), None),
        Column::new_default_text("sql".to_string(), "TEXT".to_string(), None),
    ]?;
    let logical_to_physical_map = BTreeTable::try_build_logical_to_physical_map(
        SqliteIdentRules::get(),
        &columns,
        &[],
        true,
    )?;
    Ok(BTreeTable {
        root_page: 1,
        name: Ident::internal("sqlite_schema".to_string()),
        has_rowid: true,
        is_strict: false,
        has_autoincrement: false,
        primary_key_columns: try_vec![]?,
        primary_key_placement: None,
        columns,
        foreign_keys: try_vec![]?,
        check_constraints: try_vec![]?,
        rowid_alias_conflict_clause: None,
        primary_key_constraint_name: None,
        unique_sets: try_vec![]?,
        has_virtual_columns: false,
        has_generated_columns: false,
        logical_to_physical_map,
        schema_order: None,
        column_dependencies: Default::default(),
    })
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct Index {
    /// The name of the index, as the CREATE INDEX statement wrote it. An
    /// automatic index has the name that SQLite gives it, which has the
    /// table name as the CREATE TABLE statement wrote it.
    pub name: Ident,
    pub table_name: String,
    pub root_page: i64,
    pub columns: Vec<IndexColumn>,
    pub unique: bool,
    pub(crate) ephemeral: bool,
    /// Does the index have a rowid as the last column?
    /// This is the case for btree indexes (persistent or ephemeral) that
    /// have been created based on a table with a rowid.
    /// For example, WITHOUT ROWID tables and SELECT DISTINCT ephemeral indexes
    /// will not have a rowid.
    pub has_rowid: bool,
    /// The WHERE clause of a partial index, as the schema SQL wrote it. It is
    /// not bound.
    pub where_clause: Option<Box<Expr>>,
    /// For an automatic index: bound WHERE terms of the statement. Only rows
    /// for which they are true go into the index. This is not a partial index
    /// WHERE clause, so no code binds it as a schema expression.
    pub(crate) prefilter: Option<Box<Expr>>,
    pub index_method: Option<Arc<dyn IndexMethodAttachment>>,
    /// ON CONFLICT clause from the constraint definition (PRIMARY KEY or UNIQUE).
    pub(crate) on_conflict: Option<ResolveType>,
    /// Explicit constraint name from `CONSTRAINT name UNIQUE/PRIMARY KEY`, if any.
    pub constraint_name: Option<String>,
    /// The expressions of the index. None for an index that has no expression.
    pub(crate) bound: Bound<BoundIndexExpressions>,
}

/// The index expressions and the WHERE clause of an index, bound to
/// [ast::TableInternalId::SELF_TABLE] as SQLite's sqlite3ResolveSelfReference binds
/// them.
#[derive(Debug, Clone)]
pub(crate) struct BoundIndexExpressions {
    /// One item for each index column. The item of a column that is not an
    /// expression is None.
    pub(crate) keys: Vec<Option<Expr>>,
    pub(crate) where_clause: Option<Expr>,
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct IndexColumn {
    pub name: String,
    pub order: SortOrder,
    pub nulls_order: Option<NullsOrder>,
    /// the position of the column in the source table.
    /// for example:
    /// CREATE TABLE t (a,b,c)
    /// CREATE INDEX idx ON t(b)
    /// b.pos_in_table == 1
    pub pos_in_table: usize,
    pub collation: CollationSeq,
    /// The COLLATE the index or constraint SQL names for this column, if any.
    /// Reading the schema again keeps it even when the column's own
    /// collation has changed since, as after ALTER COLUMN.
    pub(crate) explicit_collation: Option<TextCollation>,
    pub default: Option<Box<Expr>>,
    /// Expression for expression indexes, as written. None for simple column
    /// indexes. A column that is a virtual generated column also has its
    /// expression as written here, but it is still a column: see
    /// [IndexColumn::expression]. [Index::bound] has the bound expressions.
    pub expr: Option<Box<Expr>>,
}

macro_rules! impl_effective_nulls_order {
    ($ty:ty) => {
        impl $ty {
            pub fn effective_nulls_order_when_iterated(
                &self,
                iter_dir: $crate::translate::plan::IterationDirection,
            ) -> crate::ast::NullsOrder {
                match iter_dir {
                    $crate::translate::plan::IterationDirection::Forwards => {
                        self.effective_nulls_order()
                    }
                    $crate::translate::plan::IterationDirection::Backwards => {
                        self.effective_nulls_order().reverse()
                    }
                }
            }

            pub fn effective_nulls_order(&self) -> crate::ast::NullsOrder {
                self.nulls_order
                    .unwrap_or_else(|| crate::ast::NullsOrder::default_for(self.order))
            }
        }
    };
}

pub(crate) use impl_effective_nulls_order;

impl_effective_nulls_order!(IndexColumn);

impl IndexColumn {
    /// An ascending key column with the given name, position and collation.
    pub fn new(name: impl ToString, pos_in_table: usize, collation: CollationSeq) -> Self {
        Self {
            name: name.to_string(),
            order: SortOrder::Asc,
            nulls_order: None,
            pos_in_table,
            collation,
            explicit_collation: None,
            default: None,
            expr: None,
        }
    }

    /// The expression of an expression index column such as `lower(name)`.
    /// None for a table column, including a virtual generated column: its
    /// value is read like any column's, with the column type's ENCODE, so an
    /// index on it holds the same values as an index on a stored column.
    pub fn expression(&self) -> Option<&Expr> {
        if self.pos_in_table == EXPR_INDEX_SENTINEL {
            Some(
                self.expr
                    .as_deref()
                    .expect("an expression index column has an expression"),
            )
        } else {
            None
        }
    }

    /// Ascending BINARY key columns with the given names, in order.
    pub fn new_many<I>(names: I) -> Vec<Self>
    where
        I: IntoIterator,
        I::Item: ToString,
        I::IntoIter: ExactSizeIterator,
    {
        let iter = names.into_iter();
        let mut cols = <Vec<_> as TursoVecExt<_>>::with_capacity(iter.len());

        iter.enumerate()
            .map(|(i, name)| Self {
                name: name.to_string(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: i,
                collation: CollationSeq::BINARY,
                explicit_collation: None,
                default: None,
                expr: None,
            })
            .for_each(|col| cols.push(col));

        cols
    }
}

/// The name that SQLite gives automatic index `name` of `table`: the name
/// with the table name as the CREATE TABLE statement wrote it. A row of
/// sqlite_schema that an older Turso version wrote has the name with the
/// table name in lowercase.
fn written_automatic_index_name(name: &str, table: &BTreeTable) -> String {
    crate::util::renamed_automatic_index_name(name, table.name.as_str(), table.name.as_str())
        .unwrap_or_else(|| name.to_string())
}

impl Index {
    pub fn from_sql(
        dialect: &dyn crate::dialect::Dialect,
        syms: &SymbolTable,
        sql: &str,
        root_page: i64,
        table: &BTreeTable,
        schema: &Schema,
    ) -> Result<Index> {
        let cmd = crate::dialect::parse_statement(dialect, sql)?;
        match cmd {
            Some(Cmd::Stmt(Stmt::CreateIndex {
                idx_name,
                tbl_name,
                columns,
                unique,
                where_clause,
                using,
                with_clause,
                ..
            })) => {
                let index_name = normalize_ident(schema.ident_rules(), idx_name.name.as_str());
                let index_columns = resolve_sorted_columns(table, &columns, schema, syms, dialect)?;
                if let Some(using) = using {
                    if where_clause.is_some() {
                        bail_parse_error!("custom index module do not support partial indices");
                    }
                    if unique {
                        bail_parse_error!("custom index module do not support UNIQUE indices");
                    }
                    let parameters = resolve_index_method_parameters(with_clause)?;
                    let Some(module) = syms.index_methods.get(using.as_str()) else {
                        bail_parse_error!("unknown module name: '{}'", using);
                    };
                    let configuration = IndexMethodConfiguration {
                        table_name: table.name.key(),
                        index_name,
                        columns: index_columns.try_clone()?,
                        parameters,
                    };
                    let descriptor = module.attach(dialect, &configuration)?;
                    Ok(Index {
                        name: Ident::with_rules(
                            idx_name.name.as_str().to_string(),
                            schema.ident_rules(),
                        ),
                        table_name: normalize_ident(schema.ident_rules(), tbl_name.as_str()),
                        root_page,
                        columns: index_columns,
                        unique: false,
                        ephemeral: false,
                        has_rowid: table.has_rowid,
                        where_clause: None,
                        prefilter: None,
                        index_method: Some(descriptor),
                        on_conflict: None,
                        constraint_name: None,
                        bound: None,
                    })
                } else {
                    Ok(Index {
                        name: Ident::with_rules(
                            idx_name.name.as_str().to_string(),
                            schema.ident_rules(),
                        ),
                        table_name: normalize_ident(schema.ident_rules(), tbl_name.as_str()),
                        root_page,
                        columns: index_columns,
                        unique,
                        ephemeral: false,
                        has_rowid: table.has_rowid,
                        where_clause,
                        prefilter: None,
                        index_method: None,
                        on_conflict: None,
                        constraint_name: None,
                        bound: None,
                    })
                }
            }
            _ => todo!("Expected create index statement"),
        }
    }

    /// Check if this is an expression index.
    pub(crate) fn is_expression_index(&self) -> bool {
        self.columns.iter().any(|c| c.expr.is_some())
    }

    /// The bound expression of the key column at `pos`, or None when the
    /// column is not an expression.
    pub(crate) fn bound_key_expr(&self, pos: usize) -> Option<&Expr> {
        self.columns[pos].expression()?;
        bound(&self.bound).keys[pos].as_ref()
    }

    /// The bound expression whose value the key column at `pos` holds: the
    /// key expression, or the expression of a virtual generated column of
    /// the table, whose columns are `columns`. None for a column that has no
    /// expression.
    pub(crate) fn index_column_expr<'a>(
        &'a self,
        pos: usize,
        columns: &'a [Column],
    ) -> Option<&'a Expr> {
        match self.columns[pos].expression() {
            Some(_) => self.bound_key_expr(pos),
            None => columns
                .get(self.columns[pos].pos_in_table)
                .filter(|column| column.is_virtual_generated())
                .and_then(Column::bound_generated_expr),
        }
    }

    /// The bound WHERE clause of a partial index.
    pub(crate) fn bound_where_clause(&self) -> Option<&Expr> {
        self.where_clause.as_ref()?;
        bound(&self.bound).where_clause.as_ref()
    }

    /// Whether the index has an expression that [Schema::bind_schema_expressions]
    /// binds.
    fn has_expressions(&self) -> bool {
        self.where_clause.is_some() || self.columns.iter().any(|c| c.expression().is_some())
    }

    /// check if this is special backing_btree index created and managed by custom index_method
    pub(crate) fn is_backing_btree_index(&self) -> bool {
        self.index_method
            .as_ref()
            .is_some_and(|x| x.definition().backing_btree)
    }

    /// Whether this schema index owns a B-tree root page.
    pub(crate) fn is_btree_backed(&self) -> bool {
        self.index_method.is_none() || self.is_backing_btree_index()
    }

    pub fn automatic_from_primary_key(
        table: &BTreeTable,
        auto_index: (String, i64), // name, root_page
        column_count: usize,
        conflict_clause: Option<ResolveType>,
        constraint_columns: &[UniqueSetColumn],
        constraint_name: Option<String>,
        typer: Option<&dyn crate::dialect::DialectTyper>,
    ) -> Result<Index> {
        let has_primary_key_index =
            table.get_rowid_alias_column().is_none() && !table.primary_key_columns.is_empty();
        assert!(has_primary_key_index);
        let (index_name, root_page) = auto_index;

        let mut primary_keys = Vec::try_with_capacity_ext(column_count)?;
        for (i, (col_name, order)) in table.primary_key_columns.iter().enumerate() {
            let Some((pos_in_table, _)) = table.get_column(col_name) else {
                return Err(crate::LimboError::UndefinedColumn(format!(
                    "Column {} not found in table {}",
                    col_name,
                    table.name.key()
                )));
            };
            let (_, column) = table.get_column(col_name).unwrap();
            let explicit_collation = constraint_columns.get(i).and_then(|c| c.collation);
            let collation = match explicit_collation {
                Some(collation) => CollationSeq::Text(collation),
                None => column.key_collation(typer, crate::dialect::KeyRequirement::Order)?,
            };
            primary_keys
                .push_within_capacity(IndexColumn {
                    name: normalize_ident(table.name.rules(), col_name),
                    order: *order,
                    nulls_order: constraint_columns.get(i).and_then(|c| c.nulls_order),
                    pos_in_table,
                    collation,
                    explicit_collation,
                    default: column.default.clone(),
                    expr: None,
                })
                .expect("primary key index columns vector was preallocated");
        }

        assert!(primary_keys.len() == column_count);

        Ok(Index {
            name: Ident::with_rules(
                written_automatic_index_name(index_name.as_str(), table),
                table.name.rules(),
            ),
            table_name: table.name.key(),
            root_page,
            columns: primary_keys,
            unique: true,
            ephemeral: false,
            has_rowid: table.has_rowid,
            where_clause: None,
            prefilter: None,
            index_method: None,
            on_conflict: conflict_clause,
            constraint_name,
            bound: None,
        })
    }

    pub fn automatic_from_unique(
        table: &BTreeTable,
        auto_index: (String, i64), // name, root_page
        column_indices_and_sort_orders: Vec<(usize, SortOrder)>,
        conflict_clause: Option<ResolveType>,
        constraint_columns: &[UniqueSetColumn],
        constraint_name: Option<String>,
        typer: Option<&dyn crate::dialect::DialectTyper>,
    ) -> Result<Index> {
        let (index_name, root_page) = auto_index;

        let mut unique_cols = Vec::try_with_capacity_ext(column_indices_and_sort_orders.len())?;
        for (i, (pos, sort_order)) in column_indices_and_sort_orders.iter().enumerate() {
            let Some((pos_in_table, col)) = table
                .columns
                .iter()
                .enumerate()
                .find(|(pos_in_table, _)| pos == pos_in_table)
            else {
                return Err(crate::LimboError::UndefinedColumn(format!(
                    "Unique constraint column not found in table {}",
                    table.name.key()
                )));
            };
            let explicit_collation = constraint_columns.get(i).and_then(|c| c.collation);
            let collation = match explicit_collation {
                Some(collation) => CollationSeq::Text(collation),
                None => col.key_collation(typer, crate::dialect::KeyRequirement::Order)?,
            };
            unique_cols
                .push_within_capacity(IndexColumn {
                    name: normalize_ident(table.name.rules(), col.name.as_str()),
                    order: *sort_order,
                    nulls_order: constraint_columns.get(i).and_then(|c| c.nulls_order),
                    pos_in_table,
                    collation,
                    explicit_collation,
                    default: col.default.clone(),
                    expr: None,
                })
                .expect("unique index columns vector was preallocated");
        }

        Ok(Index {
            name: Ident::with_rules(
                written_automatic_index_name(index_name.as_str(), table),
                table.name.rules(),
            ),
            table_name: table.name.key(),
            root_page,
            columns: unique_cols,
            unique: true,
            ephemeral: false,
            has_rowid: table.has_rowid,
            where_clause: None,
            prefilter: None,
            index_method: None,
            on_conflict: conflict_clause,
            constraint_name,
            bound: None,
        })
    }

    /// Given a column position in the table, return the position in the index.
    /// Returns None if the column is not found in the index.
    /// For example, given:
    /// CREATE TABLE t (a, b, c)
    /// CREATE INDEX idx ON t(b)
    /// then column_table_pos_to_index_pos(1) returns Some(0)
    pub(crate) fn column_table_pos_to_index_pos(&self, table_pos: usize) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.pos_in_table == table_pos && c.expr.is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::cannot_parse::DialectThatCannotParse;

    #[derive(Debug)]
    struct EncodedWithoutOrder;

    impl crate::types::Type for EncodedWithoutOrder {
        fn name(&self) -> &str {
            "encoded_without_order"
        }

        fn params(&self) -> std::vec::Vec<ast::TypeParam> {
            std::vec![ast::TypeParam {
                name: "value".to_string(),
                ty: Some("any".to_string()),
            }]
        }

        fn base(&self) -> &str {
            "text"
        }

        fn order(&self) -> crate::types::Order {
            crate::types::Order::Unordered
        }
    }

    #[test]
    fn a_type_that_computes_with_stored_values_is_sorted_only_if_it_says_so() {
        let type_def = TypeDef::builtin(&EncodedWithoutOrder).unwrap();
        assert!(!type_def.is_sortable());
    }

    #[test]
    #[should_panic(expected = "kinds of type price were read before they were worked out")]
    fn reading_the_kind_of_a_type_not_yet_worked_out_panics() {
        let body = ast::CreateTypeBody::Enum {
            labels: std::vec![ast::EnumLabel {
                label: "cheap".to_string(),
                id: Some(1),
            }],
            identity: Some(1),
        };
        let price = TypeDef::from_create_type(
            &crate::type_ordering::EnumRanks::default(),
            crate::type_ordering::RankSource::Loaded,
            "price",
            &body,
            String::new(),
        )
        .unwrap();
        price.stored_type();
    }

    #[test]
    fn persisted_materialized_views_are_loaded_in_dependency_order() {
        let (views, dialect) = stored_views_selecting_from(&[
            ("third", "second", 5),
            ("first", "base", 3),
            ("second", "first", 4),
        ]);

        let ordered = Schema::new()
            .order_persisted_views(&dialect, views)
            .unwrap();
        assert_eq!(
            ordered
                .into_iter()
                .map(|(name, _)| name)
                .collect::<std::vec::Vec<_>>(),
            vec!["first", "second", "third"]
        );
    }

    #[test]
    fn ordinary_and_materialized_views_share_dependency_order() {
        let (views, mut dialect) = stored_views_selecting_from(&[
            ("third", "second", 0),
            ("first", "base", 0),
            ("second", "first", 4),
        ]);
        for index in [0, 1] {
            let Stmt::CreateMaterializedView {
                view_name,
                columns,
                select,
                ..
            } = dialect.views[index].1.clone()
            else {
                unreachable!()
            };
            dialect.views[index].1 = Stmt::CreateView {
                temporary: false,
                if_not_exists: false,
                view_name,
                columns,
                select,
            };
        }
        let ordered = Schema::new()
            .order_persisted_views(&dialect, views)
            .unwrap();
        assert_eq!(
            ordered
                .into_iter()
                .map(|(name, _)| name)
                .collect::<std::vec::Vec<_>>(),
            vec!["first", "second", "third"]
        );
    }

    #[test]
    fn persisted_materialized_view_cycle_is_corrupt() {
        let (views, dialect) = stored_views_selecting_from(&[
            ("left_view", "right_view", 3),
            ("right_view", "left_view", 4),
        ]);

        let error = Schema::new()
            .order_persisted_views(&dialect, views)
            .unwrap_err();
        assert!(matches!(error, LimboError::Corrupt(_)));
    }

    /// Materialized views as stored in `sqlite_schema`, given as
    /// `(view, table it selects every row of, root page)`, and a dialect
    /// that reads their SQL.
    fn stored_views_selecting_from(
        views: &[(&str, &str, i64)],
    ) -> (HashMap<String, StoredView>, StoredViewsDialect) {
        let mut stored = HashMap::default();
        let mut dialect = StoredViewsDialect { views: vec![] };
        for &(view, table, root_page) in views {
            let sql = format!("CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {table}");
            stored.insert(
                view.to_string(),
                (NamespaceId::ROOT, sql.clone(), root_page),
            );
            dialect
                .views
                .push((sql, create_materialized_view_selecting_from(view, table)));
        }
        (stored, dialect)
    }

    /// `CREATE MATERIALIZED VIEW <view> AS SELECT * FROM <table>`
    fn create_materialized_view_selecting_from(view: &str, table: &str) -> Stmt {
        let name = |name: &str| ast::QualifiedName::single(Name::exact(name.to_string()));
        Stmt::CreateMaterializedView {
            if_not_exists: false,
            view_name: name(view),
            columns: std::vec![],
            select: ast::Select {
                with: None,
                body: ast::SelectBody {
                    select: ast::OneSelect::Select {
                        distinctness: None,
                        columns: std::vec![crate::ast::ResultColumn::Star],
                        from: Some(ast::FromClause {
                            select: Box::new(ast::SelectTable::Table(name(table), None, None)),
                            joins: std::vec![],
                        }),
                        where_clause: None,
                        group_by: None,
                        window_clause: std::vec![],
                    },
                    compounds: std::vec![],
                },
                order_by: std::vec![],
                limit: None,
            },
        }
    }

    /// A dialect that reads only the SQL of the views it holds, each given
    /// with the statement it reads as.
    struct StoredViewsDialect {
        views: Vec<(String, Stmt)>,
    }

    #[turso_macros::delegate(to = DialectThatCannotParse)]
    impl crate::dialect::Dialect for StoredViewsDialect {
        fn name(&self) -> &'static str {
            "stored-views"
        }

        fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
            self.parse_internal(sql)
        }

        fn parse_internal(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
            match self.views.iter().find(|(view_sql, _)| view_sql == sql) {
                Some((_, stmt)) => Ok((Some(Cmd::Stmt(stmt.clone())), sql.len())),
                None => DialectThatCannotParse.parse_internal(sql),
            }
        }
    }

    #[test]
    fn incompatible_materialized_view_can_be_removed() {
        let mut schema = Schema::new();
        let root = schema.namespace_mut(NamespaceId::ROOT);
        root.view_maps_mut()
            .incompatible_views
            .insert("old_view".to_string());
        root.view_maps_mut()
            .incompatible_materialized_view_roots
            .insert("old_view".to_string(), 42);
        root.view_maps_mut()
            .table_to_materialized_views
            .insert("base".to_string(), vec!["old_view".to_string()]);

        assert!(schema.materialized_view_exists(NamespaceId::ROOT, "old_view"));
        assert_eq!(
            schema.incompatible_materialized_view_root(NamespaceId::ROOT, "old_view"),
            Some(42)
        );
        schema.remove_view(NamespaceId::ROOT, "old_view").unwrap();
        assert!(!schema.materialized_view_exists(NamespaceId::ROOT, "old_view"));
        assert!(!schema.is_incompatible_view(NamespaceId::ROOT, "old_view"));
        assert!(schema
            .get_dependent_materialized_views(NamespaceId::ROOT, "base")
            .is_empty());
    }

    #[test]
    fn stateless_materialized_view_requires_current_version_marker() -> Result<()> {
        fn add_marker(schema: &mut Schema, name: &str, root_page: i64) -> Result<()> {
            let version =
                Column::new_default_integer("version".to_string(), "INTEGER".to_string(), None);
            schema.add_btree_table(
                NamespaceId::ROOT,
                Arc::new(BTreeTable::new(
                    crate::schema::ident::SqliteIdentRules::get(),
                    root_page,
                    name.to_string(),
                    vec![],
                    vec![version],
                    BTreeCharacteristics::HAS_ROWID,
                    vec![],
                    vec![],
                    vec![],
                    None,
                )),
            )
        }

        let mut schema = Schema::new();
        assert!(!schema.has_compatible_materialized_view_storage(NamespaceId::ROOT, "stateless"));

        let old_version = DBSP_CIRCUIT_VERSION - 1;
        let other_view_marker = format!("{DBSP_METADATA_TABLE_PREFIX}{old_version}_stateless__n1");
        add_marker(&mut schema, &other_view_marker, 2)?;
        assert!(
            !schema.dbsp_storage_version_mismatch(NamespaceId::ROOT, "stateless"),
            "a similarly prefixed view must not own this view's version marker"
        );

        let current_marker = dbsp_version_marker_table_name("stateless");
        add_marker(&mut schema, &current_marker, 3)?;
        assert!(schema.has_compatible_materialized_view_storage(NamespaceId::ROOT, "stateless"));

        let old_marker = format!("{DBSP_METADATA_TABLE_PREFIX}{old_version}_stateless");
        add_marker(&mut schema, &old_marker, 4)?;
        assert!(!schema.has_compatible_materialized_view_storage(NamespaceId::ROOT, "stateless"));
        Ok(())
    }

    use crate::alloc::vec;

    #[test]
    fn test_column_definition_flag_conversion() {
        for bits in 0..=u8::MAX {
            let Some(flags) = FromDefinitionFlags::from_bits(bits) else {
                continue;
            };
            let mut expected = ColDefFlags::empty();
            for (name, _) in flags.iter_names() {
                expected.insert(ColDefFlags::from_name(name).expect("column flag must exist"));
            }
            assert_eq!(ColDefFlags::from_def_flags(&flags), expected, "{flags:?}");
        }
    }

    #[test]
    fn test_from_definition_flags_with() {
        let flags = FromDefinitionFlags::empty().with(FromDefinitionFlags::InStrictTable, true);
        assert_eq!(flags, FromDefinitionFlags::InStrictTable);
        assert_eq!(flags.with(FromDefinitionFlags::InStrictTable, true), flags);
        assert_eq!(flags.with(FromDefinitionFlags::empty(), false), flags);
        assert_eq!(
            flags.with(FromDefinitionFlags::InStrictTable, false),
            FromDefinitionFlags::empty()
        );
        assert_eq!(
            FromDefinitionFlags::empty()
                .with(FromDefinitionFlags::InStrictTable, true)
                .with(FromDefinitionFlags::InStrictTable, false)
                .with(FromDefinitionFlags::InStrictTable, true),
            FromDefinitionFlags::InStrictTable
        );
    }

    #[test]
    fn test_coldef_flags_with() {
        let flags = ColDefFlags::PrimaryKey | ColDefFlags::Hidden;
        assert_eq!(
            flags.with(ColDefFlags::NotNull, true),
            ColDefFlags::PrimaryKey | ColDefFlags::Hidden | ColDefFlags::NotNull
        );
        assert_eq!(
            flags.with(ColDefFlags::PrimaryKey, false),
            ColDefFlags::Hidden
        );
        assert_eq!(flags.with(ColDefFlags::NotNull, false), flags);
        assert_eq!(flags.with(ColDefFlags::empty(), false), flags);
        assert_eq!(
            ColDefFlags::empty()
                .with(ColDefFlags::PrimaryKey | ColDefFlags::RowIdAlias, true)
                .with(ColDefFlags::PrimaryKey, false)
                .with(ColDefFlags::NotNull, true),
            ColDefFlags::RowIdAlias | ColDefFlags::NotNull
        );
    }

    #[test]
    fn test_column_definition_flags_preserve_properties() {
        for bits in 0..=u8::MAX {
            let Some(flags) = ColDefFlags::from_bits(bits) else {
                continue;
            };
            let column = Column::new(
                "a".to_string(),
                "ANY".to_string(),
                None,
                None,
                Type::Numeric,
                Some(TextCollation::NoCase),
                ColDef {
                    flags,
                    notnull_conflict_clause: Some(ResolveType::Ignore),
                },
            );
            for (actual, flag) in [
                (column.primary_key(), ColDefFlags::PrimaryKey),
                (column.is_rowid_alias(), ColDefFlags::RowIdAlias),
                (column.explicit_notnull(), ColDefFlags::ExplicitNotNull),
                (column.unique(), ColDefFlags::Unique),
                (column.hidden(), ColDefFlags::Hidden),
            ] {
                assert_eq!(actual, flags.contains(flag), "{flags:?}: {flag:?}");
            }
            assert_eq!(
                column.notnull(),
                flags.intersects(ColDefFlags::NotNull | ColDefFlags::RowIdAlias),
                "{flags:?}"
            );
            assert_eq!(column.ty(), Type::Numeric, "{flags:?}");
            assert_eq!(
                column.text_collation(),
                Some(TextCollation::NoCase),
                "{flags:?}"
            );
            assert_eq!(
                column.notnull_conflict_clause,
                Some(ResolveType::Ignore),
                "{flags:?}"
            );
            let affinity = if flags.contains(ColDefFlags::InStrictTable) {
                Affinity::Blob
            } else {
                Affinity::Numeric
            };
            assert_eq!(column.affinity(), affinity, "{flags:?}");
        }
    }

    #[test]
    fn test_sqlite_schema() -> Result<()> {
        let expected = r#"CREATE TABLE sqlite_schema (type TEXT, name TEXT, tbl_name TEXT, rootpage INT, sql TEXT)"#;
        let actual = sqlite_schema_table()?.to_sql();
        assert_eq!(expected, actual);
        Ok(())
    }

    #[test]
    fn test_automatic_index_nonexistent_column() {
        // Create a table with a primary key column that doesn't exist in the table
        let columns = vec![Column::new_default_integer(
            "a".to_string(),
            "INT".to_string(),
            None,
        )];
        let logical_to_physical_map =
            BTreeTable::build_logical_to_physical_map(SqliteIdentRules::get(), &columns, &[], true);
        let table = BTreeTable {
            root_page: 0,
            name: Ident::internal("t1".to_string()),
            has_rowid: true,
            is_strict: false,
            has_autoincrement: false,
            primary_key_columns: vec![("nonexistent".to_string(), SortOrder::Asc)],
            primary_key_placement: Some(ConstraintPlacement::Table),
            columns,
            unique_sets: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            rowid_alias_conflict_clause: None,
            primary_key_constraint_name: None,
            has_virtual_columns: false,
            has_generated_columns: false,
            logical_to_physical_map,
            schema_order: None,
            column_dependencies: Default::default(),
        };

        let result = Index::automatic_from_primary_key(
            &table,
            ("sqlite_autoindex_t1_1".to_string(), 2),
            1,
            None,
            &[],
            None,
            None,
        );
        assert!(result.is_err());
    }

    fn indices(mask: &ColumnMask) -> Vec<usize> {
        let mut v: Vec<usize> = mask.iter().try_collect().unwrap();
        v.sort_unstable();
        v
    }

    fn stored(bits: &ColumnMask) -> Vec<usize> {
        let mut v: Vec<usize> = bits.iter().try_collect().unwrap();
        v.sort_unstable();
        v
    }

    #[test]
    fn gencol_graph_no_virtual_columns() -> Result<()> {
        let t = table_t(vec![stored_column("a"), stored_column("b")])?;
        assert_eq!(indices(&t.columns_affected_by_update([0])?), vec![0]);
        assert_eq!(indices(&t.columns_affected_by_update([0, 1])?), vec![0, 1]);
        assert_eq!(stored(&t.dependencies_of_columns([0])?), vec![0]);
        assert_eq!(stored(&t.dependencies_of_columns([])?), Vec::<usize>::new());
        Ok(())
    }

    #[test]
    fn gencol_graph_linear_chain() -> Result<()> {
        let t = table_t(vec![
            stored_column("a"),
            virtual_column("b", &["a"]),
            virtual_column("c", &["b"]),
        ])?;
        // affected-by({a}) = {a, b, c}
        assert_eq!(indices(&t.columns_affected_by_update([0])?), vec![0, 1, 2]);
        // affected-by({b}) = {b, c} (b is virtual, but updating it still propagates through dependents)
        assert_eq!(indices(&t.columns_affected_by_update([1])?), vec![1, 2]);
        // deps-of({c}) = {a} (transitive stored deps of virtual c)
        assert_eq!(stored(&t.dependencies_of_columns([2])?), vec![0]);
        // deps-of({b}) = {a}
        assert_eq!(stored(&t.dependencies_of_columns([1])?), vec![0]);
        // deps-of({a}) = {a} (stored target included)
        assert_eq!(stored(&t.dependencies_of_columns([0])?), vec![0]);
        Ok(())
    }

    #[test]
    fn gencol_graph_diamond() -> Result<()> {
        let t = table_t(vec![
            stored_column("a"),
            virtual_column("b", &["a"]),
            virtual_column("c", &["a"]),
            virtual_column("d", &["b", "c"]),
        ])?;
        assert_eq!(
            indices(&t.columns_affected_by_update([0])?),
            vec![0, 1, 2, 3]
        );
        assert_eq!(stored(&t.dependencies_of_columns([3])?), vec![0]);
        assert_eq!(stored(&t.dependencies_of_columns([1])?), vec![0]);
        assert_eq!(
            indices(&t.columns_with_dependencies([3])?),
            vec![0, 1, 2, 3]
        );
        assert_eq!(indices(&t.columns_with_dependencies([1])?), vec![0, 1]);
        assert_eq!(indices(&t.columns_with_dependencies([0])?), vec![0]);
        Ok(())
    }

    #[test]
    fn gencol_graph_multiple_stored_roots() -> Result<()> {
        let t = table_t(vec![
            stored_column("a"),
            stored_column("b"),
            virtual_column("c", &["a", "b"]),
        ])?;
        assert_eq!(indices(&t.columns_affected_by_update([0])?), vec![0, 2]);
        assert_eq!(indices(&t.columns_affected_by_update([1])?), vec![1, 2]);
        assert_eq!(
            indices(&t.columns_affected_by_update([0, 1])?),
            vec![0, 1, 2]
        );
        assert_eq!(stored(&t.dependencies_of_columns([2])?), vec![0, 1]);
        Ok(())
    }

    #[test]
    fn gencol_graph_empty_input() -> Result<()> {
        let t = table_t(vec![stored_column("a"), virtual_column("b", &["a"])])?;
        assert!(t.columns_affected_by_update(std::iter::empty())?.is_empty());
        assert!(t.dependencies_of_columns(std::iter::empty())?.is_empty());
        Ok(())
    }

    #[test]
    fn gencol_graph_disjoint_components() -> Result<()> {
        let t = table_t(vec![
            stored_column("a"),
            virtual_column("b", &["a"]),
            stored_column("c"),
            virtual_column("d", &["c"]),
        ])?;
        assert_eq!(indices(&t.columns_affected_by_update([0])?), vec![0, 1]);
        assert_eq!(indices(&t.columns_affected_by_update([2])?), vec![2, 3]);
        assert_eq!(stored(&t.dependencies_of_columns([1])?), vec![0]);
        assert_eq!(stored(&t.dependencies_of_columns([3])?), vec![2]);
        Ok(())
    }

    #[test]
    fn gencol_graph_deep_chain() -> Result<()> {
        // Build 50-long chain: c0 (stored), c1 := c0, c2 := c1, ... c49 := c48.
        let t = table_t(chain(50))?;
        // affected-by({c0}) = {c0..c49}
        let affected = t.columns_affected_by_update([0])?;
        assert_eq!(affected.count(), 50);
        // deps-of({c49}) = {c0}
        assert_eq!(stored(&t.dependencies_of_columns([49])?), vec![0]);
        Ok(())
    }

    #[test]
    fn gencol_graph_very_deep_chain_no_stack_overflow() -> Result<()> {
        // Validates that the iterative Kahn's + DP don't blow the stack on
        // realistic worst-case generated-column depth.
        let t = table_t(chain(500))?;
        assert_eq!(t.columns_affected_by_update([0])?.count(), 500);
        assert_eq!(stored(&t.dependencies_of_columns([499])?), vec![0]);
        Ok(())
    }

    #[test]
    fn gencol_graph_rowid_sentinel_passthrough() -> Result<()> {
        let t = table_t(vec![stored_column("a"), virtual_column("b", &["a"])])?;
        let affected = t.columns_affected_by_update([ROWID_SENTINEL])?;
        // ROWID_SENTINEL is preserved in the mask flag but does not propagate through the graph
        // (no generated column can depend on ROWID_SENTINEL directly).
        assert!(affected.get(ROWID_SENTINEL));
        assert_eq!(affected.count(), 1);
        Ok(())
    }

    #[test]
    fn gencol_graph_transpose_duality() -> Result<()> {
        let t = table_t(vec![
            stored_column("a"),
            virtual_column("b", &["a"]),
            virtual_column("c", &["b"]),
            virtual_column("d", &["a", "c"]),
        ])?;
        let graph = t.column_graph()?;
        // j ∈ dependencies[i] iff i ∈ dependents[j]
        for i in 0..graph.dependencies.len() {
            for j in graph.dependencies[i].iter() {
                assert!(
                    graph.dependents[j].get(i),
                    "transpose violated: {j} is in dependencies[{i}] but {i} is not in dependents[{j}]"
                );
            }
            for j in graph.dependents[i].iter() {
                assert!(
                    graph.dependencies[j].get(i),
                    "transpose violated: {j} is in dependents[{i}] but {i} is not in dependencies[{j}]"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn gencol_graph_idempotence() -> Result<()> {
        // affected_by(affected_by(xs)) == affected_by(xs).
        let t = table_t(vec![
            stored_column("a"),
            stored_column("b"),
            virtual_column("c", &["a"]),
            virtual_column("d", &["b", "c"]),
        ])?;
        let once = t.columns_affected_by_update([0, 1])?;
        let twice = t.columns_affected_by_update(once.iter())?;
        assert_eq!(indices(&twice), indices(&once));
        Ok(())
    }

    #[test]
    fn gencol_graph_union_monotonicity() -> Result<()> {
        // affected_by(A ∪ B) == affected_by(A) ∪ affected_by(B).
        let t = table_t(vec![
            stored_column("a"),
            stored_column("b"),
            virtual_column("c", &["a"]),
            virtual_column("d", &["b"]),
            virtual_column("e", &["c", "d"]),
        ])?;
        let mut expected = t.columns_affected_by_update([0])?;
        let b_mask = t.columns_affected_by_update([1])?;
        expected.union_with(&b_mask).unwrap();
        let union_mask = t.columns_affected_by_update([0, 1])?;
        assert_eq!(indices(&union_mask), indices(&expected));
        Ok(())
    }

    #[test]
    #[allow(clippy::redundant_clone)]
    fn gencol_graph_clone_invalidates_cache() -> Result<()> {
        // After cloning a BTreeTable, the cache is fresh. Mutating columns on
        // the clone via `columns_mut()` keeps it fresh; `prepare_generated_columns`
        // rebuilds correctly.
        let original = table_t(vec![stored_column("a"), virtual_column("b", &["a"])])?;
        // Force the cache to be populated on the original.
        let _ = original.columns_affected_by_update([0])?;
        assert!(original.peek_column_dependencies().is_some());

        // Clone: ResetOnClone makes the cloned cache empty. We keep a real clone
        // (not a move) because the point of the test is that Clone produces a
        // fresh cache independently from the original.
        let cloned = original.clone();
        assert!(cloned.peek_column_dependencies().is_none());
        // Original's cache is still populated — clone didn't touch it.
        assert!(original.peek_column_dependencies().is_some());

        // The clone still returns correct results — cache rebuilds lazily.
        assert_eq!(
            indices(&cloned.columns_affected_by_update([0])?),
            vec![0, 1]
        );
        assert!(cloned.peek_column_dependencies().is_some());
        Ok(())
    }

    #[test]
    fn gencol_graph_columns_mut_invalidates_cache() -> Result<()> {
        let mut t = table_t(vec![stored_column("a"), virtual_column("b", &["a"])])?;
        // Force the cache to be populated.
        let _ = t.columns_affected_by_update([0])?;
        assert!(t.peek_column_dependencies().is_some());

        // Any access through columns_mut() wipes the cache, even if we don't mutate.
        let _ = t.columns_mut();
        assert!(t.peek_column_dependencies().is_none());
        Ok(())
    }

    #[test]
    fn gencol_graph_of_table_without_generated_columns_is_built_on_first_use() -> Result<()> {
        let t = table_t(vec![stored_column("a"), stored_column("b")])?;
        assert!(t.peek_column_dependencies().is_none());

        assert_eq!(indices(&t.columns_affected_by_update([0])?), vec![0]);
        assert!(t.peek_column_dependencies().is_some());
        Ok(())
    }

    #[test]
    fn schema_copy_shares_a_table_until_the_copy_changes_it() -> Result<()> {
        let mut schema = Schema::new();
        let mut table = table_t(vec![stored_column("a"), stored_column("b")])?;
        table.root_page = 2;
        schema.add_btree_table(NamespaceId::ROOT, Arc::new(table))?;

        let mut copy = schema.try_clone()?;
        assert!(Arc::ptr_eq(
            &schema.get_table(NamespaceId::ROOT, "t").unwrap(),
            &copy.get_table(NamespaceId::ROOT, "t").unwrap()
        ));

        let table = Arc::make_mut(copy.table_mut(NamespaceId::ROOT, "t").unwrap());
        Arc::make_mut(table.btree_mut().unwrap()).root_page = 3;
        let root_page = |schema: &Schema| {
            schema
                .get_btree_table(NamespaceId::ROOT, "t")
                .unwrap()
                .root_page
        };
        assert_eq!(root_page(&schema), 2);
        assert_eq!(root_page(&copy), 3);
        Ok(())
    }

    /// A rowid table named `t` with the given columns, set up the way a
    /// `CREATE TABLE` sets up its generated columns.
    fn table_t(columns: Vec<Column>) -> Result<BTreeTable> {
        let mut table = BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            0,
            "t".to_string(),
            vec![],
            columns,
            BTreeCharacteristics::HAS_ROWID,
            vec![],
            vec![],
            vec![],
            None,
        );
        table.prepare_generated_columns()?;
        Ok(table)
    }

    /// A column without a declared type, like `a` in `CREATE TABLE t(a)`.
    fn stored_column(name: &str) -> Column {
        Column::new(
            name.to_string(),
            String::new(),
            None,
            None,
            Type::Null,
            None,
            ColDef::default(),
        )
    }

    /// A virtual column that adds up the named columns, like
    /// `c AS (a + b) VIRTUAL`.
    fn virtual_column(name: &str, sources: &[&str]) -> Column {
        let expr = sources
            .iter()
            .map(|source| Expr::Id(ast::Name::exact(source.to_string())))
            .reduce(|sum, next| Expr::Binary(Box::new(sum), ast::Operator::Add, Box::new(next)))
            .expect("a generated column needs at least one source column");
        Column::new(
            name.to_string(),
            String::new(),
            None,
            Some(GeneratedType::new(Box::new(expr), false)),
            Type::Null,
            None,
            ColDef::default(),
        )
    }

    /// Columns `c0` to `c{len - 1}` where `c0` is stored and each later
    /// column is a virtual copy of the one before it.
    fn chain(len: usize) -> Vec<Column> {
        let mut columns = vec![stored_column("c0")];
        for i in 1..len {
            columns.push(virtual_column(&format!("c{i}"), &[&format!("c{}", i - 1)]));
        }
        columns
    }

    /// `install_sequence_descriptor` must surface an error when the
    /// persisted metadata is invalid (e.g. min > max) rather than
    /// silently dropping the sequence. The internal backing table is
    /// the only persistent record of the sequence; a silent drop would
    /// manifest later as a misleading "sequence does not exist" on the
    /// next nextval that masks real on-disk corruption.
    #[test]
    fn install_sequence_descriptor_rejects_invalid_metadata_with_corruption_error() {
        let mut schema = Schema::new();
        let bogus = SequenceMetadata {
            // increment of zero is universally invalid; Sequence::new
            // rejects it with a clear error.
            start: 0,
            increment: 0,
            min: 0,
            max: 100,
            cycle: false,
        };
        let result = schema.install_sequence_descriptor("broken_seq", bogus);
        let err = result.expect_err(
            "invalid persisted descriptor must surface as an error, not be silently dropped",
        );
        assert!(
            matches!(err, LimboError::Corrupt(_)),
            "expected Corrupt error for unreadable internal backing table, got: {err:?}",
        );
        assert!(
            schema
                .get_sequence(NamespaceId::ROOT, "broken_seq")
                .is_none(),
            "rejected descriptor must not land in the sequences map",
        );
    }

    #[test]
    fn set_base_affinity_is_consistent_with_accessor() {
        for affinity in [
            Affinity::Blob,
            Affinity::Text,
            Affinity::Numeric,
            Affinity::Integer,
            Affinity::Real,
            Affinity::None,
        ] {
            let mut col = Column::new(
                "x".to_string(),
                "BLOB".to_string(),
                None,
                None,
                Type::Blob,
                None,
                ColDef::default(),
            );
            col.override_affinity(affinity);
            assert_eq!(
                col.affinity(),
                affinity,
                "stored {affinity:?} but read back {:?}",
                col.affinity(),
            );
        }
    }

    #[test]
    fn column_metadata_changes_preserve_affinity() {
        for affinity in [
            Affinity::Blob,
            Affinity::Text,
            Affinity::Numeric,
            Affinity::Integer,
            Affinity::Real,
            Affinity::None,
        ] {
            let mut col = Column::new(
                "x".to_string(),
                "BLOB".to_string(),
                None,
                None,
                Type::Blob,
                None,
                ColDef::default(),
            );
            col.override_affinity(affinity);
            for enabled in [true, false] {
                col.set_rowid_alias(enabled);
                col.set_notnull(enabled);
                col.set_unique(enabled);
                col.set_hidden(enabled);
                col.set_ty(if enabled { Type::Real } else { Type::Null });
                col.set_collation(enabled.then_some(TextCollation::NoCase));
                col.set_array_dimensions(if enabled { 7 } else { 0 });
                assert_eq!(col.affinity(), affinity);
            }
        }
    }
}

mod column_info {
    use crate::schema::{ColDef, ColDefFlags, Type};
    use crate::vdbe::affinity::Affinity;

    // flags
    const F_PRIMARY_KEY: u32 = 1;
    const F_ROWID_ALIAS: u32 = 2;
    const F_NOTNULL: u32 = 4;
    const F_UNIQUE: u32 = 8;
    const F_HIDDEN: u32 = 16;

    // pack Type in the remaining bits
    const TYPE_SHIFT: u32 = 5;
    const TYPE_MASK: u32 = 0b111 << TYPE_SHIFT;

    // Bits 8-10: base type affinity. Column affinity will resolve to this
    // value only if it is > 0, else it uses ty_str.
    const BASE_AFF_SHIFT: u32 = TYPE_SHIFT + 3;
    const BASE_AFF_MASK: u32 = 0b111 << BASE_AFF_SHIFT;

    // Bits 11-13: array dimensions (0 = scalar, 1-7 = number of [] dimensions)
    const ARRAY_DIM_SHIFT: u32 = BASE_AFF_SHIFT + 3;
    const ARRAY_DIM_MASK: u32 = 0b111 << ARRAY_DIM_SHIFT;

    /// ColumnInfo packs information on a [Column] into a single `u32`.
    #[derive(Clone, Debug)]
    pub struct ColumnInfo(u32);

    pub(super) struct NewColumnInfoParams<'a> {
        pub(super) ty: Type,
        pub(super) coldef: &'a ColDef,
    }

    impl ColumnInfo {
        #[inline]
        pub fn new(params: NewColumnInfoParams) -> Self {
            let mut raw: u32 = 0;

            raw |= (params.ty as u32) << TYPE_SHIFT;
            if params.coldef.flags.contains(ColDefFlags::PrimaryKey) {
                raw |= F_PRIMARY_KEY
            }
            if params.coldef.flags.contains(ColDefFlags::RowIdAlias) {
                raw |= F_ROWID_ALIAS
            }
            if params.coldef.flags.contains(ColDefFlags::NotNull) {
                raw |= F_NOTNULL
            }
            if params.coldef.flags.contains(ColDefFlags::Unique) {
                raw |= F_UNIQUE
            }
            if params.coldef.flags.contains(ColDefFlags::Hidden) {
                raw |= F_HIDDEN
            }

            Self(raw)
        }

        #[inline]
        pub(super) fn primary_key(&self) -> bool {
            self.0 & F_PRIMARY_KEY != 0
        }

        #[inline]
        pub(super) fn is_rowid_alias(&self) -> bool {
            self.0 & F_ROWID_ALIAS != 0
        }

        #[inline]
        pub(super) fn set_primary_key(&mut self, v: bool) {
            self.set_flag(F_PRIMARY_KEY, v);
        }

        #[inline]
        pub(super) fn set_rowid_alias(&mut self, v: bool) {
            self.set_flag(F_ROWID_ALIAS, v);
        }

        #[inline]
        pub(super) fn notnull(&self) -> bool {
            self.0 & F_NOTNULL != 0
        }

        #[inline]
        pub(super) fn set_notnull(&mut self, v: bool) {
            self.set_flag(F_NOTNULL, v);
        }

        #[inline]
        pub(super) fn unique(&self) -> bool {
            self.0 & F_UNIQUE != 0
        }

        #[inline]
        pub(super) fn set_unique(&mut self, v: bool) {
            self.set_flag(F_UNIQUE, v);
        }

        #[inline]
        fn set_flag(&mut self, mask: u32, val: bool) {
            if val {
                self.0 |= mask
            } else {
                self.0 &= !mask
            }
        }

        #[inline]
        pub(super) fn hidden(&self) -> bool {
            self.0 & F_HIDDEN != 0
        }

        #[inline]
        pub(super) fn set_hidden(&mut self, v: bool) {
            self.set_flag(F_HIDDEN, v);
        }

        #[inline]
        pub(super) fn is_array(&self) -> bool {
            (self.0 & ARRAY_DIM_MASK) != 0
        }

        #[inline]
        pub(super) fn array_dimensions(&self) -> u32 {
            (self.0 & ARRAY_DIM_MASK) >> ARRAY_DIM_SHIFT
        }

        #[inline]
        pub(super) fn set_array_dimensions(&mut self, dims: u32) {
            assert!(
                dims <= crate::ast::MAX_ARRAY_DIMENSIONS,
                "array dimensions must be <= {}",
                crate::ast::MAX_ARRAY_DIMENSIONS
            );
            self.0 = (self.0 & !ARRAY_DIM_MASK) | (dims << ARRAY_DIM_SHIFT);
        }

        #[inline]
        pub(super) fn ty(&self) -> Type {
            let v = ((self.0 & TYPE_MASK) >> TYPE_SHIFT) as u8;
            Type::from_bits(v)
        }

        #[inline]
        pub(super) fn set_ty(&mut self, ty: Type) {
            self.0 = (self.0 & !TYPE_MASK) | (((ty as u32) << TYPE_SHIFT) & TYPE_MASK);
        }

        #[inline]
        pub(super) fn affinity(&self) -> Affinity {
            let v = (self.0 & BASE_AFF_MASK) >> BASE_AFF_SHIFT;
            Affinity::from_repr(v).expect("column affinity must be initialized")
        }

        #[inline]
        pub(super) fn override_affinity(&mut self, affinity: Affinity) {
            let v: u32 = affinity as u32;
            self.0 = (self.0 & !BASE_AFF_MASK) | ((v << BASE_AFF_SHIFT) & BASE_AFF_MASK);
        }
    }
}
