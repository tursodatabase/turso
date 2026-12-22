use std::{borrow::Borrow, cmp::Ordering, collections::HashMap, hash::Hasher, str::FromStr as _};

use crate::ast::{self, Expr, UnaryOperator};
use crate::dialect::{
    CastContext, Dialect, DialectOrdering, KeyRequirement, OperandType, OperatorChoice, Untyped,
};
use branches::{likely, unlikely};
use compact_str::CompactString;
use icu_collator::{options::CollatorOptions, Collator, CollatorBorrowed};
use icu_locale::Locale;
use smallvec::SmallVec;

use crate::{
    function::ExternalCollation,
    function::ResultType,
    schema::{Schema, TypeDef},
    sync::{Arc, LazyLock, RwLock, Weak},
    translate::{
        catalog::CatalogContext,
        emitter::Resolver,
        expr::{
            common_type_input, expr_dialect_type,
            expr_type::{
                first_and_third_arguments, iif_values, query_column_type, same_type_def, type_of,
                type_ordering, ExprType,
            },
            row_value_component_expr, row_value_len, typing_context,
        },
        expr_context::{ExprContext, ExprProperties},
        plan::{Plan, SelectPlan, TableReferences},
    },
    type_ordering::TypeOrdering,
    types::ValueRef,
    LimboError, Numeric, Result,
};

/// How two values compare.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub enum CollationSeq {
    /// SQLite's comparison: values of different kinds order as NULL, numbers,
    /// text, blobs; numbers compare numerically, blobs byte by byte, and two
    /// texts with the text collation.
    Text(TextCollation),
    /// The order of a custom type, such as numeric's order by value. It
    /// decides how every pair of values compares. A comparison gets it when an
    /// operand's type has an order.
    Type(TypeOrdering),
    /// Compares two non-NULL keys with the typed dialect's comparison function.
    /// The call can fail, so use [Self::try_compare].
    Dialect(Arc<DialectOrdering>),
}

/// How two texts compare under SQLite's comparison.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub enum TextCollation {
    Binary,
    NoCase,
    Rtrim,
    Locale(LocaleCollationId),
    /// A collation that an application registered on a connection, by its
    /// number in [CUSTOM_COLLATIONS]. Two registrations of the same name get
    /// different numbers.
    Custom(u32),
}

/// Every registered custom collation, by its number in [CollationSeq::Custom].
/// Comparing with a custom collation looks up its callback here, so the
/// comparison works without a connection.
///
/// An entry is removed when its [ExternalCollation] is dropped. A connection
/// keeps its custom collations alive while they are registered, and a program
/// keeps the ones of its connection alive while it exists, so every
/// `CollationSeq::Custom` that a plan or a program holds has an entry.
static CUSTOM_COLLATIONS: LazyLock<RwLock<CustomCollations>> =
    LazyLock::new(|| RwLock::new(CustomCollations::default()));

#[derive(Default)]
struct CustomCollations {
    next_number: u32,
    by_number: HashMap<u32, Weak<ExternalCollation>>,
}

impl CollationSeq {
    pub const BINARY: Self = Self::Text(TextCollation::Binary);
    pub const NOCASE: Self = Self::Text(TextCollation::NoCase);
    pub(crate) const RTRIM: Self = Self::Text(TextCollation::Rtrim);

    pub fn new(collation: &str) -> crate::Result<Self> {
        TextCollation::new(collation).map(Self::Text)
    }

    /// The collation for comparing values the engine made itself: rowids,
    /// counters, rows of sqlite_schema, encoded records. It compares bytes
    /// like BINARY. A comparison of user values gets its collation from
    /// [comparison_collation] or [expr_collation] instead, so the two kinds of
    /// comparison look different in the code.
    pub const fn for_internal_values() -> Self {
        Self::BINARY
    }

    #[inline]
    pub(crate) const fn is_custom(&self) -> bool {
        matches!(self, Self::Text(TextCollation::Custom(_)))
    }

    /// Whether values can be hashed so that values this collation calls equal
    /// get the same hash. A custom collation is an arbitrary callback, so
    /// queries that compare with one must not use a hash table.
    #[inline]
    pub(crate) const fn can_hash(&self) -> bool {
        !self.is_custom() && !matches!(self, Self::Dialect(_))
    }

    pub fn name(&self) -> String {
        match self {
            Self::Text(collation) => collation.name(),
            Self::Type(ordering) => ordering.name().to_string(),
            Self::Dialect(ordering) => {
                let function = ordering.order.compare;
                let function = function.expect("a dialect order has a comparison function");
                format!("function {}", function.0)
            }
        }
    }

    /// Whether `lhs` and `rhs` are equal under this collation (same result as
    /// `self.compare(lhs, rhs).is_eq()`).
    #[turso_macros::spec(ensures: |out| *out == self.compare(lhs, rhs).is_eq())]
    #[inline(always)]
    pub(crate) fn values_equal(&self, lhs: ValueRef, rhs: ValueRef) -> bool {
        let Self::Text(collation) = self else {
            return self.compare(lhs, rhs).is_eq();
        };
        match (lhs, rhs) {
            (ValueRef::Numeric(Numeric::Integer(a)), ValueRef::Numeric(Numeric::Integer(b))) => {
                a == b
            }
            (ValueRef::Text(lhs), ValueRef::Text(rhs)) => {
                if let Some(equal) =
                    collation.bytes_equal(lhs.as_str().as_bytes(), rhs.as_str().as_bytes())
                {
                    return equal;
                }

                collation
                    .compare_strings(lhs.as_str(), rhs.as_str())
                    .is_eq()
            }
            (ValueRef::Blob(lhs), ValueRef::Blob(rhs)) => lhs == rhs,
            (ValueRef::Null, ValueRef::Null) => true,
            (ValueRef::Numeric(a), ValueRef::Numeric(b)) => a == b,
            (ValueRef::Null | ValueRef::Numeric(_) | ValueRef::Text(_) | ValueRef::Blob(_), _) => {
                false
            }
        }
    }

    /// Orders two values. With a type's order, as the type orders them.
    /// Otherwise values of different kinds order as NULL, numbers, text,
    /// blobs, and two texts compare with the text collation.
    /// Panics for a typed dialect's order. Use [Self::try_compare] for it.
    #[inline(always)]
    pub fn compare(&self, lhs: ValueRef, rhs: ValueRef) -> Ordering {
        match (self, lhs, rhs) {
            (Self::Type(ordering), _, _) => ordering.compare(lhs, rhs),
            (Self::Text(collation), ValueRef::Text(lhs), ValueRef::Text(rhs)) => {
                collation.compare_strings(lhs.as_str(), rhs.as_str())
            }
            (Self::Text(_), _, _) => lhs.cmp(&rhs),
            (Self::Dialect(_), _, _) => {
                unreachable!("a dialect comparison can fail: use CollationSeq::try_compare")
            }
        }
    }

    /// Fails for a stored value that the order of its type cannot read.
    #[inline(always)]
    pub(crate) fn check_stored(&self, value: ValueRef) -> Result<()> {
        match self {
            Self::Type(ordering) => ordering.check_stored(value),
            Self::Text(_) => Ok(()),
            // The dialect's comparison function fails for a value that it cannot read.
            Self::Dialect(_) => Ok(()),
        }
    }

    /// [Self::compare] for the two sides of a comparison operator, which
    /// fails where the type's [TypeOrdering::compare_operands] does.
    #[inline(always)]
    pub(crate) fn compare_operands(&self, lhs: ValueRef, rhs: ValueRef) -> Result<Ordering> {
        match self {
            Self::Type(ordering) => ordering.compare_operands(lhs, rhs),
            Self::Text(_) => Ok(self.compare(lhs, rhs)),
            Self::Dialect(ordering) => ordering.compare(lhs, rhs),
        }
    }

    /// Compares two stored keys. Fails for a stored value that the type's order cannot read,
    /// and when the typed dialect's comparison function fails.
    #[inline(always)]
    pub(crate) fn try_compare(&self, lhs: ValueRef, rhs: ValueRef) -> Result<Ordering> {
        match self {
            Self::Text(_) | Self::Type(_) => {
                self.check_stored(lhs)?;
                self.check_stored(rhs)?;
                Ok(self.compare(lhs, rhs))
            }
            Self::Dialect(ordering) => ordering.compare(lhs, rhs),
        }
    }

    /// Feeds `value` to `hasher` so that values that [Self::compare] calls
    /// equal hash the same. Integers hash like the equal REAL, so 10 and 10.0
    /// land in the same bucket.
    #[inline]
    pub(crate) fn hash_value(&self, value: ValueRef, hasher: &mut impl Hasher) {
        let collation = match self {
            Self::Type(ordering) => return ordering.hash(value, hasher),
            Self::Text(collation) => collation,
            Self::Dialect(_) => {
                unreachable!("a hash table never has a dialect key: see CollationSeq::can_hash")
            }
        };
        const NULL_HASH: u8 = 0;
        const INT_HASH: u8 = 1;
        const FLOAT_HASH: u8 = 2;
        const TEXT_HASH: u8 = 3;
        const BLOB_HASH: u8 = 4;
        match value {
            ValueRef::Null => hasher.write_u8(NULL_HASH),
            ValueRef::Numeric(Numeric::Integer(i)) => {
                let f = i as f64;
                if (f as i64) == i && f.is_finite() {
                    hasher.write_u8(FLOAT_HASH);
                    hasher.write(&crate::Double::new(f).canonical_bits().to_le_bytes());
                } else {
                    // The REAL would lose precision, so no REAL can equal this integer.
                    hasher.write_u8(INT_HASH);
                    hasher.write_i64(i);
                }
            }
            ValueRef::Numeric(Numeric::Float(f)) => {
                hasher.write_u8(FLOAT_HASH);
                hasher.write(&f.canonical_bits().to_le_bytes());
            }
            ValueRef::Text(text) => {
                hasher.write_u8(TEXT_HASH);
                collation.hash_text(text.as_str(), hasher);
            }
            ValueRef::Blob(blob) => {
                hasher.write_u8(BLOB_HASH);
                hasher.write(blob);
            }
        }
    }
}

impl TextCollation {
    /// Gives a new custom collation a number and returns the
    /// [ExternalCollation] that `new_external` makes for it. Comparisons with
    /// the collation call that ExternalCollation's callback.
    pub(crate) fn new_custom(
        new_external: impl FnOnce(Self) -> ExternalCollation,
    ) -> Arc<ExternalCollation> {
        let mut registry = CUSTOM_COLLATIONS.write();
        let number = registry.next_number;
        registry.next_number = number
            .checked_add(1)
            .expect("a process registers fewer than 2^32 custom collations");
        let external = Arc::new(new_external(Self::Custom(number)));
        registry.by_number.insert(number, Arc::downgrade(&external));
        external
    }

    pub(crate) const fn is_custom(self) -> bool {
        matches!(self, Self::Custom(_))
    }

    /// Removes a custom collation whose [ExternalCollation] is being dropped.
    pub(crate) fn remove_custom(self) {
        let Self::Custom(number) = self else {
            panic!("{self:?} is not a custom collation");
        };
        CUSTOM_COLLATIONS.write().by_number.remove(&number);
    }

    /// The collation named in a COLLATE clause.
    pub fn new(collation: &str) -> crate::Result<Self> {
        match crate::util::fold_ascii_case(collation).as_ref() {
            "binary" => return Ok(Self::Binary),
            "nocase" => return Ok(Self::NoCase),
            "rtrim" => return Ok(Self::Rtrim),
            _ => {}
        }

        LocaleCollationRegistry::global()
            .get_or_register(collation)
            .map(Self::Locale)
    }

    pub fn name(self) -> String {
        match self {
            Self::Binary => "Binary".to_string(),
            Self::NoCase => "NoCase".to_string(),
            Self::Rtrim => "RTrim".to_string(),
            Self::Locale(id) => LocaleCollationRegistry::global().name(id),
            Self::Custom(number) => custom_collation(number).name.clone(),
        }
    }

    #[inline]
    fn hash_text(self, text: &str, hasher: &mut impl Hasher) {
        match self {
            Self::Binary => hasher.write(text.as_bytes()),
            Self::NoCase => {
                // Stops at the first NUL like the comparison does. Fold in
                // 64-byte stack chunks so the hasher mixes whole words instead
                // of one byte at a time.
                hasher.write_usize(text.len());
                let mut buf = [0u8; 64];
                let mut bytes = text.as_bytes();

                while !bytes.is_empty() {
                    let chunk_len = bytes.len().min(buf.len());
                    let chunk = &bytes[..chunk_len];
                    let mut has_nul = false;

                    for (dst, &src) in buf[..chunk_len].iter_mut().zip(chunk) {
                        *dst = src.to_ascii_lowercase();
                        has_nul |= src == 0;
                    }

                    if unlikely(has_nul) {
                        let nul_pos = chunk.iter().position(|&b| b == 0).expect("has_nul is true");
                        hasher.write(&buf[..=nul_pos]);
                        break;
                    }

                    hasher.write(&buf[..chunk_len]);
                    bytes = &bytes[chunk_len..];
                }
            }
            Self::Rtrim => hasher.write(text.trim_end_matches(' ').as_bytes()),
            Self::Locale(id) => hasher.write(&LocaleCollationRegistry::global().sort_key(id, text)),
            Self::Custom(_) => {
                unreachable!("hash tables reject collations that cannot hash (see can_hash)")
            }
        }
    }

    #[inline(always)]
    fn compare_strings(self, lhs: &str, rhs: &str) -> Ordering {
        match self {
            Self::Binary => binary_cmp(lhs, rhs),
            Self::NoCase => nocase_cmp(lhs, rhs),
            Self::Rtrim => rtrim_cmp(lhs, rhs),
            Self::Locale(id) => LocaleCollationRegistry::global().compare(id, lhs, rhs),
            Self::Custom(number) => custom_collation(number).compare(lhs, rhs),
        }
    }

    /// Whether two UTF-8 texts are equal under this collation, found from
    /// their bytes. Returns `None` for a collation that must decode the
    /// characters or call back.
    #[turso_macros::spec(ensures: |out| match (out, std::str::from_utf8(lhs), std::str::from_utf8(rhs)) {
        (Some(equal), Ok(lhs), Ok(rhs)) => *equal == self.compare_strings(lhs, rhs).is_eq(),
        _ => true,
    })]
    #[inline(always)]
    pub(crate) fn bytes_equal(self, lhs: &[u8], rhs: &[u8]) -> Option<bool> {
        match self {
            Self::Binary => Some(lhs == rhs),
            Self::NoCase => Some(nocase_bytes_eq(lhs, rhs)),
            Self::Rtrim => Some(trim_ascii_spaces_end(lhs) == trim_ascii_spaces_end(rhs)),
            Self::Locale(_) | Self::Custom(_) => None,
        }
    }
}

fn custom_collation(number: u32) -> Arc<ExternalCollation> {
    // The read lock is released before the returned Arc can be dropped,
    // because dropping the last Arc takes the write lock.
    CUSTOM_COLLATIONS
        .read()
        .by_number
        .get(&number)
        .and_then(Weak::upgrade)
        .expect("a plan or program keeps its custom collations alive")
}

#[inline(always)]
fn binary_cmp(lhs: &str, rhs: &str) -> Ordering {
    lhs.cmp(rhs)
}

#[inline(always)]
fn nocase_cmp(lhs: &str, rhs: &str) -> Ordering {
    for (left, right) in lhs.bytes().zip(rhs.bytes()) {
        let left = left.to_ascii_lowercase();
        let right = right.to_ascii_lowercase();
        if left != right {
            return left.cmp(&right);
        }
        if left == 0 {
            return lhs.len().cmp(&rhs.len());
        }
    }
    lhs.len().cmp(&rhs.len())
}

#[inline(always)]
fn nocase_bytes_eq(lhs: &[u8], rhs: &[u8]) -> bool {
    if lhs.len() != rhs.len() {
        return false;
    }

    if likely(lhs.eq_ignore_ascii_case(rhs)) {
        return true;
    }

    nocase_bytes_eq_until_nul(lhs, rhs)
}

#[cold]
#[inline(never)]
fn nocase_bytes_eq_until_nul(lhs: &[u8], rhs: &[u8]) -> bool {
    for (&left, &right) in lhs.iter().zip(rhs) {
        let left = left.to_ascii_lowercase();
        let right = right.to_ascii_lowercase();

        if left != right {
            return false;
        }

        if left == 0 {
            return true;
        }
    }

    true
}

#[inline(always)]
fn trim_ascii_spaces_end(mut bytes: &[u8]) -> &[u8] {
    while let Some((&b' ', rest)) = bytes.split_last() {
        bytes = rest;
    }

    bytes
}

#[inline(always)]
fn rtrim_cmp(lhs: &str, rhs: &str) -> Ordering {
    lhs.trim_end_matches(' ').cmp(rhs.trim_end_matches(' '))
}

impl std::fmt::Display for TextCollation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.name())
    }
}

impl std::fmt::Display for CollationSeq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.name())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct LocaleCollationId(u16);

impl LocaleCollationId {
    fn from_index(index: usize) -> Result<Self> {
        if index > u16::MAX as usize {
            return Err(crate::LimboError::ParseError(
                "too many locale collation sequences".to_string(),
            ));
        }
        Ok(Self(index as u16))
    }
}

struct LocaleCollation {
    name: String,
    collator: CollatorBorrowed<'static>,
}

struct LocaleCollationRegistry {
    collations: RwLock<Vec<LocaleCollation>>,
}

impl LocaleCollationRegistry {
    fn global() -> &'static Self {
        static REGISTRY: LazyLock<LocaleCollationRegistry> =
            LazyLock::new(|| LocaleCollationRegistry {
                collations: RwLock::new(Vec::new()),
            });
        &REGISTRY
    }

    fn get_or_register(&self, name: &str) -> Result<LocaleCollationId> {
        if let Some(id) = self.find(name) {
            return Ok(id);
        }

        let locale = Locale::from_str(name).map_err(|_| {
            crate::LimboError::ParseError(format!("no such collation sequence: {name}"))
        })?;
        let collator =
            Collator::try_new(locale.into(), CollatorOptions::default()).map_err(|_| {
                crate::LimboError::ParseError(format!("no such collation sequence: {name}"))
            })?;

        let mut collations = self.collations.write();
        if let Some((idx, _)) = collations
            .iter()
            .enumerate()
            .find(|(_, collation)| collation.name.eq_ignore_ascii_case(name))
        {
            return LocaleCollationId::from_index(idx);
        }
        let id = LocaleCollationId::from_index(collations.len())?;
        collations.push(LocaleCollation {
            name: name.to_string(),
            collator,
        });
        Ok(id)
    }

    fn find(&self, name: &str) -> Option<LocaleCollationId> {
        self.collations
            .read()
            .iter()
            .enumerate()
            .find(|(_, collation)| collation.name.eq_ignore_ascii_case(name))
            .and_then(|(idx, _)| LocaleCollationId::from_index(idx).ok())
    }

    fn compare(&self, id: LocaleCollationId, lhs: &str, rhs: &str) -> Ordering {
        self.with_collation(id, |collation| collation.collator.compare(lhs, rhs))
    }

    fn sort_key(&self, id: LocaleCollationId, text: &str) -> Vec<u8> {
        self.with_collation(id, |collation| {
            let mut key = Vec::new();
            collation
                .collator
                .write_sort_key_to(text, &mut key)
                .expect("Vec collation key sink should be infallible");
            key
        })
    }

    fn name(&self, id: LocaleCollationId) -> String {
        self.with_collation(id, |collation| collation.name.clone())
    }

    fn with_collation<T>(&self, id: LocaleCollationId, f: impl FnOnce(&LocaleCollation) -> T) -> T {
        let collations = self.collations.read();
        let collation = collations
            .get(id.0 as usize)
            .expect("locale collation id should be registered");
        f(collation)
    }
}

/// The collation a comparison between `lhs` and `rhs` uses. This and
/// [expr_collation] are the only places that decide a collation from
/// expressions; every comparison, sort key, grouping key and hash key gets its
/// collation from one of them.
///
/// When an operand's type has its own order (numeric and arrays), the
/// comparison uses that order. An
/// explicit COLLATE next to such an operand, or two operands with different
/// orders, is an error, as in PostgreSQL. Otherwise the rules are SQLite's
/// (`sqlite3BinaryCompareCollSeq`):
///
/// 1. If an operand contains a COLLATE operator anywhere outside a subquery,
///    the collation of that operand is used, the left operand first.
/// 2. Otherwise the collation of an operand that is a column is used, the left
///    operand first. A column behind CAST or unary `+` still counts as a
///    column; a column inside a function call, `||`, CASE or a subquery does
///    not. A column without a declared collation has BINARY.
/// 3. Otherwise BINARY.
pub(super) fn comparison_collation(
    lhs: &Expr,
    rhs: &Expr,
    context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    comparison_collation_across_queries(lhs, context, rhs, context)
}

/// [comparison_collation] for `x IN (SELECT y ...)` and other comparisons
/// whose operands belong to different queries, so each operand's columns are
/// looked up in its own tables.
fn comparison_collation_across_queries(
    lhs: &Expr,
    lhs_context: &ExprContext<'_, '_>,
    rhs: &Expr,
    rhs_context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    if let Some(collation) = engine_order_of_typed_keys(
        [(lhs, lhs_context), (rhs, rhs_context)],
        KeyRequirement::Equality,
    )? {
        return Ok(collation);
    }
    check_comparable_exprs(lhs, lhs_context, rhs, rhs_context)?;
    if let Some(ordering) = common_type_ordering([(lhs, lhs_context), (rhs, rhs_context)])? {
        return Ok(CollationSeq::Type(ordering));
    }
    text_comparison_collation(lhs, lhs_context, rhs, rhs_context)
}

/// The text collation that `lhs` and `rhs` compare with, by rules 1 to 3 of
/// [comparison_collation].
fn text_comparison_collation(
    lhs: &Expr,
    lhs_context: &ExprContext<'_, '_>,
    rhs: &Expr,
    rhs_context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    let catalog = lhs_context.catalog();
    let collation = if has_collate_operator(lhs) {
        expr_collation_if_any(lhs, lhs_context, catalog)?
    } else if has_collate_operator(rhs) {
        expr_collation_if_any(rhs, rhs_context, catalog)?
    } else {
        match expr_collation_if_any(lhs, lhs_context, catalog)? {
            Some(collation) => Some(collation),
            None => expr_collation_if_any(rhs, rhs_context, catalog)?,
        }
    };
    Ok(CollationSeq::Text(
        collation.unwrap_or(TextCollation::Binary),
    ))
}

/// [comparison_collation_across_queries] for `x IN (SELECT ...)`, where the
/// right operand is column `column` of `query`. The column's type is the one
/// [query_column_type] gives it, which in a compound SELECT comes from every
/// SELECT, not only from `rhs`, the column of the rightmost SELECT. `rhs`
/// gives the text collation, as in SQLite.
pub(super) fn in_subquery_collation(
    lhs: &Expr,
    lhs_tables: Option<&TableReferences>,
    query: &Plan,
    column: usize,
    resolver: &Resolver,
) -> Result<CollationSeq> {
    let rhs = &query.select_result_columns()[column].expr;
    let lhs_context = ExprContext::new(lhs_tables, resolver);
    let rhs_context = ExprContext::new(Some(query.select_table_references()), resolver);
    if let Some(collation) = engine_order_of_typed_keys(
        [(lhs, lhs_context), (rhs, rhs_context)],
        KeyRequirement::Equality,
    )? {
        return Ok(collation);
    }
    let types = [
        type_of(lhs, &lhs_context.type_env()),
        query_column_type(query, column, resolver),
    ];
    check_comparable(
        &types[0],
        &types[1],
        resolver.schema(),
        resolver.catalog.dialect.as_ref(),
        resolver
            .catalog
            .dialect
            .compares_timestamp_with_timestamptz(),
    )?;
    let has_collate = has_collate_operator(lhs) || has_collate_operator(rhs);
    if let Some(ordering) = common_ordering(&types, resolver.schema(), has_collate)? {
        return Ok(CollationSeq::Type(ordering));
    }
    text_comparison_collation(lhs, &lhs_context, rhs, &rhs_context)
}

/// The collation that `x IN (y1, ..., yN)` compares with. When x or any item
/// has a type with an order, every comparison uses that order, so
/// `'10.0' IN (n)` agrees with `'10.0' = n`. Otherwise the text collation is
/// the one of x alone, as in SQLite.
pub(super) fn in_list_collation(
    lhs: &Expr,
    rhs: &[Box<Expr>],
    context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    let keys = std::iter::once(lhs)
        .chain(rhs.iter().map(|item| item.as_ref()))
        .map(|expr| (expr, context));
    if let Some(collation) = engine_order_of_typed_keys(keys, KeyRequirement::Equality)? {
        return Ok(collation);
    }
    check_in_list_comparable(lhs, rhs, context)?;
    let operands = std::iter::once(lhs)
        .chain(rhs.iter().map(|item| item.as_ref()))
        .map(|expr| (expr, context));
    if let Some(ordering) = common_type_ordering(operands)? {
        return Ok(CollationSeq::Type(ordering));
    }
    expr_text_collation(lhs, context, context.catalog()).map(CollationSeq::Text)
}

/// The collation of one expression, BINARY when it has none. Sort, grouping,
/// DISTINCT, compound select, window partition and index keys use it. An
/// expression whose type has an order uses that order.
pub(super) fn expr_collation(expr: &Expr, context: &ExprContext<'_, '_>) -> Result<CollationSeq> {
    key_collation_for(expr, context, KeyRequirement::Equality)
}

/// [expr_collation] for a sort key. In a typed dialect, the key's type must have an order.
/// Example: PostgreSQL rejects `ORDER BY x` when `x` is of type xml.
pub(super) fn sort_key_collation(
    expr: &Expr,
    context: &ExprContext<'_, '_>,
) -> Result<CollationSeq> {
    key_collation_for(expr, context, KeyRequirement::Order)
}

fn key_collation_for(
    expr: &Expr,
    context: &ExprContext<'_, '_>,
    need: KeyRequirement,
) -> Result<CollationSeq> {
    if let Some(ty) = context.dialect_type(expr)? {
        return dialect_key_collation(context.catalog().typer(), ty, need);
    }
    if let Some(ordering) = common_type_ordering([(expr, context)])? {
        return Ok(CollationSeq::Type(ordering));
    }
    expr_text_collation(expr, context, context.catalog()).map(CollationSeq::Text)
}

/// The text collation of an expression by SQLite's rules alone, BINARY when
/// it has none. A subquery or view column stores it apart from the order of
/// its type (see `Column::text_collation`), so that `CAST(col AS text)` in the
/// outer query, whose type has no order, compares with the text collation.
pub(super) fn expr_text_collation(
    expr: &Expr,
    metadata: &impl ExprProperties,
    catalog: &CatalogContext<'_>,
) -> Result<TextCollation> {
    Ok(expr_collation_if_any(expr, metadata, catalog)?.unwrap_or(TextCollation::Binary))
}

/// The collation of the first expression that has one, BINARY when none has.
///
/// SQLite uses this rule in two places: `min`, `max` and `nullif` compare their
/// arguments with the collation of the first argument that has one (functions
/// marked `SQLITE_FUNC_NEEDCOLL`), and a compound SELECT compares a result
/// column with the collation of the leftmost SELECT whose column has one.
/// Each expression comes with the context its columns refer to. As in
/// [comparison_collation], an expression whose type has an order decides.
pub(crate) fn first_collation<'a, 'c, 's: 'c>(
    exprs: impl IntoIterator<Item = (&'a Expr, ExprContext<'c, 's>)> + Clone,
) -> Result<CollationSeq> {
    if let Some(collation) = engine_order_of_typed_keys(exprs.clone(), KeyRequirement::Equality)? {
        return Ok(collation);
    }
    if let Some((_, context)) = exprs.clone().into_iter().next() {
        check_comparable_types(
            context.catalog().dialect.as_ref(),
            exprs
                .clone()
                .into_iter()
                .map(|(expr, context)| (type_of(expr, &context.type_env()), context.schema())),
        )?;
    }
    if let Some(ordering) = common_type_ordering(exprs.clone())? {
        return Ok(CollationSeq::Type(ordering));
    }
    first_text_collation(exprs).map(CollationSeq::Text)
}

/// The collation that column `column` of a compound SELECT compares with,
/// where `arms` are its SELECTs, after checking that the column's values in
/// every SELECT and every row of a VALUES list compare. The collation follows
/// the rule of [first_collation]: a SELECT or a row of a VALUES list
/// whose column has an order decides, so `SELECT n FROM t UNION SELECT 10`
/// compares in numeric order and keeps one of `10.00` and `10`. Otherwise the
/// text collation of the leftmost SELECT whose column has one, as in SQLite's
/// `multiSelectCollSeq`.
pub(super) fn compound_column_collation(
    arms: &[&SelectPlan],
    column: usize,
    resolver: &Resolver,
) -> Result<CollationSeq> {
    let values = compound_column_exprs(arms, column, resolver);
    if let Some(collation) = engine_order_of_typed_keys(values.clone(), KeyRequirement::Equality)? {
        return Ok(collation);
    }
    check_comparable_types(
        resolver.catalog.dialect.as_ref(),
        values
            .clone()
            .map(|(expr, context)| (type_of(expr, &context.type_env()), context.schema())),
    )?;
    if let Some(ordering) = common_type_ordering(values)? {
        return Ok(CollationSeq::Type(ordering));
    }
    first_text_collation(compound_result_column_exprs(arms, column, resolver))
        .map(CollationSeq::Text)
}

/// The type that the dialect gives `inputs` together: the common type of the
/// first and second input, of that type and the third, and so on, where
/// `construct` names the construct that joins input `index` to the ones before
/// it. An input with no type takes the type of the next one. None when the
/// dialect gives no type.
fn fold_common_type(
    dialect: &dyn Dialect,
    inputs: &[OperandType],
    construct: impl Fn(usize) -> &'static str,
) -> Result<Option<ast::Type>> {
    let mut common: Option<ast::Type> = None;
    let mut current = inputs[0].clone();
    for (index, next) in inputs.iter().enumerate().skip(1) {
        match dialect
            .choose_common_type(construct(index), &|| vec![current.clone(), next.clone()])?
        {
            Some(ty) => {
                current = OperandType::Registered(ty.clone());
                common = Some(ty);
            }
            None if matches!(
                current,
                OperandType::Untyped | OperandType::Unnamed | OperandType::Null
            ) =>
            {
                current = next.clone();
            }
            None => {}
        }
    }
    Ok(common)
}

/// Casts each result column of the SELECTs of a compound query to the type that
/// the dialect gives its values, as PostgreSQL does for the columns of a
/// UNION, INTERSECT and EXCEPT: it asks for the common type of the first and
/// second SELECT, of that type and the third, and so on, and every SELECT then gives
/// the last type. A dialect that gives none leaves the columns as they are. A
/// VALUES list is one of the SELECTs: its rows have one type already, and the
/// cast converts each row.
pub(super) fn cast_compound_columns(
    left: &mut [(SelectPlan, ast::CompoundOperator)],
    right_most: &mut SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    resolver.typing.unify_compound_columns(left, right_most)?;
    // With a typer, unify_compound_columns above already cast the columns. Skip the loop.
    let columns = match crate::translate::plan::result_value_types(&right_most.result_columns) {
        Some(_) => 0,
        None => right_most.result_columns.len(),
    };
    let dialect = resolver.catalog.dialect.as_ref();
    for column in 0..columns {
        if cast_compound_column_to_dialect_type(left, right_most, column, resolver)? {
            continue;
        }
        let inputs: Vec<OperandType> = left
            .iter()
            .map(|(select, _)| select)
            .chain([&*right_most])
            .map(|select| compound_input(select, column, resolver))
            .collect();
        let construct = |index: usize| match left[index - 1].1 {
            ast::CompoundOperator::Union | ast::CompoundOperator::UnionAll => "UNION",
            ast::CompoundOperator::Intersect => "INTERSECT",
            ast::CompoundOperator::Except => "EXCEPT",
        };
        let Some(ty) = fold_common_type(dialect, &inputs, construct)? else {
            continue;
        };
        for select in left
            .iter_mut()
            .map(|(select, _)| select)
            .chain([&mut *right_most])
        {
            let result_column = &mut select.result_columns[column];
            if result_column.alias.is_none() {
                result_column.alias = result_column
                    .name(&select.table_references)
                    .map(CompactString::from);
            }
            select.cast_result_column(column, &ty);
        }
    }
    for select in left
        .iter_mut()
        .map(|(select, _)| select)
        .chain([&mut *right_most])
        .filter(|select| !select.values.is_empty())
    {
        crate::translate::select::set_values_types(select, resolver);
    }
    Ok(())
}

/// [cast_compound_columns] for a typed dialect. Resolves the common type left to right:
/// the first two arms, then that type and the third arm, and so on.
/// Example: `SELECT 1::int8 UNION SELECT 2.5::float8` has a double precision column.
pub(super) fn unify_compound_columns(
    left: &mut [(SelectPlan, ast::CompoundOperator)],
    right_most: &mut SelectPlan,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<()> {
    use crate::dialect::ResultListUse;
    let operators: Vec<ast::CompoundOperator> = left.iter().map(|(_, op)| *op).collect();
    let mut arms: Vec<&mut SelectPlan> = left
        .iter_mut()
        .map(|(select, _)| select)
        .chain([right_most])
        .collect();
    // A VALUES arm already has its column types.
    for arm in arms.iter_mut().filter(|arm| arm.values.is_empty()) {
        let SelectPlan {
            result_columns,
            table_references,
            ..
        } = &mut **arm;
        typing.finish_result_list(
            result_columns,
            ResultListUse::SetOperationArm,
            table_references,
        )?;
    }
    let columns = arms[0].result_columns.len();
    for column in 0..columns {
        let mut common = None;
        // The column type at each UNION, INTERSECT or EXCEPT that removes duplicates.
        let mut key_types: Vec<ast::ValueType> = Vec::new();
        for last in 1..arms.len() {
            let place = unify_place(operators[last - 1]);
            let mut inputs: Vec<&mut Expr> = Vec::new();
            let mut tables: Vec<Option<&TableReferences>> = Vec::new();
            for arm in arms[..=last].iter_mut() {
                push_column_inputs(arm, column, &mut inputs, &mut tables);
            }
            let ty = typing.unify(&mut inputs, &tables, place)?;
            if operators[last - 1] != ast::CompoundOperator::UnionAll {
                key_types.push(ty);
            }
            common = Some(ty);
        }
        let common = common.expect("a set operation has two arms or more");
        // FIXME(pg-setop-tree): PostgreSQL removes duplicates in each operation's own column type.
        // We convert every arm to the last type first, so two different values can become equal:
        // `bigint UNION bigint UNION ALL double precision`. A plan node per operation fixes this.
        if key_types
            .iter()
            .any(|key| (key.ty.id, key.collation) != (common.ty.id, common.collation))
        {
            return Err(LimboError::NotSupported(
                "a set operation that removes duplicates before a later set operation changes the type of the column"
                    .to_string(),
            ));
        }
        for arm in arms.iter_mut() {
            arm.result_columns[column].value_type = Some(common);
        }
    }
    Ok(())
}

/// Returns the [crate::dialect::StatementTyper::unify] kind for the inputs of `operator`.
pub(super) fn unify_place(operator: ast::CompoundOperator) -> crate::dialect::UnifyKind {
    use crate::dialect::UnifyKind;
    match operator {
        ast::CompoundOperator::Union => UnifyKind::Union,
        ast::CompoundOperator::UnionAll => UnifyKind::UnionAll,
        ast::CompoundOperator::Intersect => UnifyKind::Intersect,
        ast::CompoundOperator::Except => UnifyKind::Except,
    }
}

/// Adds the expressions that give column `column` of `select` its values to `inputs`, and
/// their tables to `tables`. A VALUES list adds the value of each row.
pub(super) fn push_column_inputs<'a>(
    select: &'a mut SelectPlan,
    column: usize,
    inputs: &mut Vec<&'a mut Expr>,
    tables: &mut Vec<Option<&'a TableReferences>>,
) {
    let SelectPlan {
        result_columns,
        table_references,
        values,
        ..
    } = select;
    if values.is_empty() {
        inputs.push(&mut result_columns[column].expr);
        tables.push(Some(&*table_references));
    } else {
        for row in values.iter_mut() {
            inputs.push(&mut *row[column]);
            tables.push(Some(&*table_references));
        }
    }
}

/// What column `column` of `select` gives the common type of a compound
/// query: the type of its expression. The rows of a VALUES list have one type
/// already (see [cast_values_columns]), which the first row that is not a
/// NULL has.
fn compound_input(select: &SelectPlan, column: usize, resolver: &Resolver) -> OperandType {
    let context = ExprContext::new(Some(&select.table_references), resolver);
    let mut inputs = select
        .column_exprs(column)
        .map(|value| common_type_input(value, &context.type_env()));
    let first = inputs
        .next()
        .expect("a SELECT gives a value for each of its columns");
    let has_type = |input: &OperandType| {
        !matches!(
            input,
            OperandType::Untyped | OperandType::Unnamed | OperandType::Null
        )
    };
    if has_type(&first) {
        return first;
    }
    inputs.find(has_type).unwrap_or(first)
}

/// Casts the values of each column of a VALUES list to the type that the
/// dialect gives them together, as PostgreSQL gives a column of VALUES the
/// common type of its rows: it asks for the common type of the first and second
/// row, of that type and the third, and so on. A dialect that gives none
/// leaves the values as they are.
#[allow(clippy::vec_box)]
pub(super) fn cast_values_columns(
    values: &mut [Vec<Box<Expr>>],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    let dialect = resolver.catalog.dialect.as_ref();
    let columns = values.first().map_or(0, Vec::len);
    let context = ExprContext::new(Some(table_references), resolver);
    for column in 0..columns {
        if cast_values_column_to_dialect_type(values, column, table_references, resolver)? {
            continue;
        }
        let inputs: Vec<OperandType> = values
            .iter()
            .filter_map(|row| row.get(column))
            .map(|value| common_type_input(value, &context.type_env()))
            .collect();
        let Some(ty) = fold_common_type(dialect, &inputs, |_| "VALUES")? else {
            continue;
        };
        for row in values.iter_mut() {
            let Some(value) = row.get_mut(column) else {
                continue;
            };
            let inner = std::mem::replace(&mut **value, Expr::Literal(ast::Literal::Null));
            **value = Expr::Cast {
                expr: Box::new(inner),
                type_name: Some(ty.clone()),
            };
        }
    }
    Ok(())
}

/// Converts column `column` of every SELECT of a compound query to the common
/// dialect type of the SELECTs, as PostgreSQL types a tree of set operations
/// from the left: the common type of the first and second SELECT, then of that
/// type and the third, and so on, where a change of the common type converts
/// the SELECTs before it again. Returns false, and changes nothing, when a
/// SELECT has no dialect type for the column or the dialect converts none,
/// and the dialect lets the engine's rules type the column.
// FIXME(pg-catalog): a column that the typer can't type for every SELECT
// falls back to the engine's rules (fold_common_type), which give the same
// errors as PostgreSQL for types that can't be matched. Return SQLSTATE 0A000
// instead once the typer covers every node.
fn cast_compound_column_to_dialect_type(
    left: &mut [(SelectPlan, ast::CompoundOperator)],
    right_most: &mut SelectPlan,
    column: usize,
    resolver: &Resolver,
) -> Result<bool> {
    let dialect = resolver.catalog.dialect.typing();
    let arms: Vec<&SelectPlan> = left
        .iter()
        .map(|(select, _)| select)
        .chain([&*right_most])
        .collect();
    let mut exprs = Vec::with_capacity(arms.len());
    for select in &arms {
        let values: Vec<Expr> = select.column_exprs(column).cloned().collect();
        let mut types = values
            .iter()
            .map(|value| expr_dialect_type(value, Some(&select.table_references), resolver));
        let first = types.next().flatten();
        let Some(ty) = first.filter(|first| types.all(|ty| ty == Some(*first))) else {
            dialect.untyped(Untyped::SetInput)?;
            return Ok(false);
        };
        exprs.push((values, ty));
    }
    let mut common = exprs[0].1;
    for index in 1..exprs.len() {
        let Some(next) = dialect.common_type(&[common, exprs[index].1]) else {
            dialect.untyped(Untyped::CommonType(common, exprs[index].1))?;
            return Ok(false);
        };
        let changed = if next == common {
            index..=index
        } else {
            0..=index
        };
        for (arm, (values, ty)) in arms
            .iter()
            .zip(exprs.iter_mut())
            .take(index + 1)
            .skip(*changed.start())
        {
            let engine = typing_context(Some(&arm.table_references), resolver);
            for value in values.iter_mut() {
                let Some(converted) =
                    dialect.coerce(value, *ty, next, CastContext::Implicit, &engine)
                else {
                    dialect.untyped(Untyped::Conversion {
                        from: *ty,
                        to: next,
                        context: CastContext::Implicit,
                    })?;
                    return Ok(false);
                };
                *value = converted;
            }
            *ty = next;
        }
        common = next;
    }
    for (select, (values, _)) in left
        .iter_mut()
        .map(|(select, _)| select)
        .chain([&mut *right_most])
        .zip(exprs)
    {
        let result_column = &mut select.result_columns[column];
        if result_column.alias.is_none() {
            result_column.alias = result_column
                .name(&select.table_references)
                .map(CompactString::from);
        }
        select.set_column_exprs(column, values);
    }
    Ok(true)
}

/// Converts column `column` of every row of a VALUES list to the common dialect
/// type of the rows, as PostgreSQL does (transformValuesClause). Returns false,
/// and changes nothing, when a row has no dialect type for the column or the
/// dialect converts none, and the dialect lets the engine's rules type the
/// column.
// FIXME(pg-catalog): a column that the typer can't type for every row
// falls back to the engine's rules (fold_common_type), which give the same
// errors as PostgreSQL for types that can't be matched. Return SQLSTATE 0A000
// instead once the typer covers every node.
#[allow(clippy::vec_box)]
fn cast_values_column_to_dialect_type(
    values: &mut [Vec<Box<Expr>>],
    column: usize,
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<bool> {
    let dialect = resolver.catalog.dialect.typing();
    let mut types = Vec::with_capacity(values.len());
    for row in values.iter() {
        let Some(ty) = row
            .get(column)
            .and_then(|value| expr_dialect_type(value, Some(table_references), resolver))
        else {
            dialect.untyped(Untyped::SetInput)?;
            return Ok(false);
        };
        types.push(ty);
    }
    let Some(common) = dialect.common_type(&types) else {
        let other = types
            .iter()
            .find(|ty| **ty != types[0])
            .unwrap_or(&types[0]);
        dialect.untyped(Untyped::CommonType(types[0], *other))?;
        return Ok(false);
    };
    let engine = typing_context(Some(table_references), resolver);
    let mut converted = Vec::with_capacity(values.len());
    for (row, ty) in values.iter().zip(&types) {
        let Some(value) = dialect.coerce(&row[column], *ty, common, CastContext::Implicit, &engine)
        else {
            dialect.untyped(Untyped::Conversion {
                from: *ty,
                to: common,
                context: CastContext::Implicit,
            })?;
            return Ok(false);
        };
        converted.push(value);
    }
    for (row, value) in values.iter_mut().zip(converted) {
        *row[column] = value;
    }
    Ok(true)
}

/// Sets the type of each column of a VALUES list to the common type of its values.
/// Example: `VALUES (1), (2.5)` has one numeric column.
#[allow(clippy::vec_box)]
pub(super) fn unify_values_columns(
    values: &mut [Vec<Box<Expr>>],
    result_columns: &mut [crate::translate::plan::ResultSetColumn],
    table_references: &TableReferences,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<()> {
    for (column, result_column) in result_columns.iter_mut().enumerate() {
        let mut inputs: Vec<&mut Expr> = values
            .iter_mut()
            .filter_map(|row| row.get_mut(column))
            .map(|value| &mut **value)
            .collect();
        let tables = vec![Some(table_references); inputs.len()];
        let common = typing.unify(&mut inputs, &tables, crate::dialect::UnifyKind::Values)?;
        for value in inputs {
            typing.finish_expr(
                value,
                crate::dialect::ExprClauseKind::ValuesRow,
                Some(table_references),
            )?;
        }
        result_column.value_type = Some(common);
    }
    Ok(())
}

/// The collation of a compound SELECT's ORDER BY term `column COLLATE name`,
/// where `arms` are its SELECTs. The COLLATE applies to the column of every
/// SELECT, so it is an error when any of them has a type that takes none, as
/// in a comparison.
pub(super) fn compound_order_by_collation(
    arms: &[&SelectPlan],
    column: usize,
    explicit_collation: TextCollation,
    resolver: &Resolver,
) -> Result<CollationSeq> {
    common_ordering_of(compound_column_exprs(arms, column, resolver), true)?;
    Ok(CollationSeq::Text(explicit_collation))
}

/// Column `column` of every SELECT in `arms`, every row of a VALUES list
/// included, each with the context its columns refer to.
fn compound_column_exprs<'a, 's>(
    arms: &'a [&'a SelectPlan],
    column: usize,
    resolver: &'a Resolver<'s>,
) -> impl Iterator<Item = (&'a Expr, ExprContext<'a, 's>)> + Clone + 'a {
    arms.iter().flat_map(move |select| {
        let context = ExprContext::new(Some(&select.table_references), resolver);
        select.column_exprs(column).map(move |expr| (expr, context))
    })
}

/// The result column `column` of every SELECT in `arms`, each with the context
/// its columns refer to. The result columns of a VALUES list hold placeholders
/// that have no collation, so a COLLATE in a row of a VALUES list does not
/// decide the collation of a compound SELECT.
fn compound_result_column_exprs<'a, 's>(
    arms: &'a [&'a SelectPlan],
    column: usize,
    resolver: &'a Resolver<'s>,
) -> impl Iterator<Item = (&'a Expr, ExprContext<'a, 's>)> + Clone + 'a {
    arms.iter().map(move |select| {
        (
            &select.result_columns[column].expr,
            ExprContext::new(Some(&select.table_references), resolver),
        )
    })
}

/// The text collation of the first expression that has one, BINARY when none
/// has.
fn first_text_collation<'a, 'c, 's: 'c>(
    exprs: impl IntoIterator<Item = (&'a Expr, ExprContext<'c, 's>)>,
) -> Result<TextCollation> {
    for (expr, context) in exprs {
        if let Some(collation) = expr_collation_if_any(expr, &context, context.catalog())? {
            return Ok(collation);
        }
    }
    Ok(TextCollation::Binary)
}

/// Returns the collation for keys of the dialect type `ty`: BINARY when
/// [crate::dialect::KeyOrder::native_order] is true, else the type's comparison function.
/// Fails when the type has no order of kind `need`. Example: `ORDER BY` on an xml column.
pub(crate) fn dialect_key_collation(
    typer: &dyn crate::dialect::DialectTyper,
    ty: ast::ValueType,
    need: KeyRequirement,
) -> Result<CollationSeq> {
    key_order_collation(typer, ty, typer.key_order(ty, need)?)
}

/// [dialect_key_collation] for a caller that already has the type's `order`.
pub(super) fn key_order_collation(
    typer: &dyn crate::dialect::DialectTyper,
    ty: ast::ValueType,
    order: crate::dialect::KeyOrder,
) -> Result<CollationSeq> {
    if order.native_order {
        return Ok(CollationSeq::BINARY);
    }
    // FIXME(pg-hash-opclass): PostgreSQL groups a type that has equality but no order (such as
    // xid) with its hash functions. We find equal keys only through an order.
    DialectOrdering::new(typer, ty, order)?
        .map(|ordering| CollationSeq::Dialect(Arc::new(ordering)))
        .ok_or_else(no_native_comparison_error)
}

/// Returns BINARY when all `keys` have one dialect type that sorts by its stored value,
/// and None in SQLite. Fails for any other typed keys.
// FIXME(pg-opfamily): hand-codes PostgreSQL's pg_amop and pg_amproc choice for these keys.
fn engine_order_of_typed_keys<'a, 'c, 's: 'c, C: Borrow<ExprContext<'c, 's>>>(
    keys: impl IntoIterator<Item = (&'a Expr, C)>,
    need: KeyRequirement,
) -> Result<Option<CollationSeq>> {
    let mut common: Option<(ast::ValueType, &dyn crate::dialect::DialectTyper)> = None;
    for (key, context) in keys {
        let context: ExprContext<'c, 's> = *context.borrow();
        let Some(ty) = context.dialect_type(key)? else {
            return Ok(None);
        };
        match common {
            Some((other, _)) if other != ty => return Err(no_native_comparison_error()),
            _ => common = Some((ty, context.catalog().typer())),
        }
    }
    match common {
        Some((ty, typer)) => engine_order_collation(typer, ty, need).map(Some),
        None => Ok(None),
    }
}

/// Returns BINARY when keys of the dialect type `ty` sort by their stored values, for
/// example int4. Fails for any other type and when the type has no order.
pub(super) fn engine_order_collation(
    typer: &dyn crate::dialect::DialectTyper,
    ty: ast::ValueType,
    need: KeyRequirement,
) -> Result<CollationSeq> {
    if typer.key_order(ty, need)?.native_order {
        return Ok(CollationSeq::BINARY);
    }
    Err(no_native_comparison_error())
}

pub(crate) fn no_native_comparison_error() -> LimboError {
    LimboError::NotSupported("a key that the engine cannot compare as the dialect does".to_string())
}

/// The order that values compared with each other use when one of them has a
/// type with an order. Text collations do not apply to such types, so an
/// explicit COLLATE among them is an error, and so are two different orders:
/// PostgreSQL has no operator that compares numeric with an array. An
/// explicit COLLATE is also an error when any of the values has a custom type
/// that takes no COLLATE, such as `d = '2024-01-02' COLLATE nocase` for a
/// date column d.
fn common_type_ordering<'a, 'c, 's: 'c, C: Borrow<ExprContext<'c, 's>>>(
    exprs: impl IntoIterator<Item = (&'a Expr, C)> + Clone,
) -> Result<Option<TypeOrdering>> {
    let has_collate = exprs
        .clone()
        .into_iter()
        .any(|(expr, _)| has_collate_operator(expr));
    common_ordering_of(exprs, has_collate)
}

/// The one order among the types of `exprs`, as [common_type_ordering]
/// decides it. `has_collate` says whether a COLLATE applies to the values.
fn common_ordering_of<'a, 'c, 's: 'c, C: Borrow<ExprContext<'c, 's>>>(
    exprs: impl IntoIterator<Item = (&'a Expr, C)>,
    has_collate: bool,
) -> Result<Option<TypeOrdering>> {
    // Most comparisons have two operands; keep their types off the heap.
    let mut types: SmallVec<[ExprType; 2]> = SmallVec::new();
    let mut schema = None;
    for (expr, context) in exprs {
        let context: ExprContext<'c, 's> = *context.borrow();
        types.push(type_of(expr, &context.type_env()));
        schema.get_or_insert(context.schema());
    }
    match schema {
        Some(schema) => common_ordering(&types, schema, has_collate),
        None => Ok(None),
    }
}

/// The one order among values of `types`, as [common_type_ordering] decides
/// it. `has_collate` says whether a COLLATE applies to the values. Every
/// COLLATE that applies to a value is checked here, through [operand_order].
fn common_ordering(
    types: &[ExprType],
    schema: &Schema,
    has_collate: bool,
) -> Result<Option<TypeOrdering>> {
    let mut found: Option<(TypeOrdering, &ExprType)> = None;
    let mut array_of_unknown_elements = None;
    for ty in types {
        let ordering = match operand_order(ty, schema, has_collate)? {
            OperandOrder::None => continue,
            OperandOrder::ArrayOfUnknownElements => {
                array_of_unknown_elements.get_or_insert(ty);
                continue;
            }
            OperandOrder::Type(ordering) => ordering,
        };
        match found {
            None => found = Some((ordering, ty)),
            Some((other, _)) if other == ordering => found = Some((ordering, ty)),
            Some((_, other_ty)) => return Err(cannot_compare(other_ty, ty)),
        }
    }
    match (found, array_of_unknown_elements) {
        (None, Some(_)) => Ok(Some(TypeOrdering::array())),
        (Some((other, other_ty)), Some(array_ty))
            if ![TypeOrdering::array(), TypeOrdering::text_array()].contains(&other) =>
        {
            Err(cannot_compare(other_ty, array_ty))
        }
        (found, _) => Ok(found.map(|(ordering, _)| ordering)),
    }
}

/// How the values of a table or index column of type `ty` compare: the order
/// of its type when it has one, otherwise the explicit COLLATE, if any. A type
/// with its own order doesn't accept a COLLATE, and neither does a custom type
/// that isn't text.
pub(crate) fn key_collation(
    explicit_collation: Option<TextCollation>,
    ty: &ExprType,
    schema: &Schema,
) -> Result<Option<CollationSeq>> {
    let ordering = common_ordering(
        std::slice::from_ref(ty),
        schema,
        explicit_collation.is_some(),
    )?;
    Ok(match ordering {
        Some(ordering) => Some(CollationSeq::Type(ordering)),
        None => explicit_collation.map(CollationSeq::Text),
    })
}

/// Fails when `operand`, the operand of a COLLATE operator, has a type that
/// takes no COLLATE, such as `d COLLATE nocase` for a date d.
pub(super) fn check_collate_operand(operand: &Expr, context: &ExprContext<'_, '_>) -> Result<()> {
    common_ordering_of([(operand, context)], true).map(|_| ())
}

/// Fails when `expr` itself, not counting its operands, applies a COLLATE to
/// a type that takes none or compares two types with different orders. These
/// are the errors that compiling `expr` would give, found by the same
/// checks, so that `WHERE 0 AND d = 'x' COLLATE nocase` fails like
/// `WHERE d = 'x' COLLATE nocase` for a date d.
pub(super) fn check_expr_collation(expr: &Expr, context: &ExprContext<'_, '_>) -> Result<()> {
    match expr {
        Expr::Collate(operand, _) => check_collate_operand(operand, context),
        Expr::Binary(lhs, op, rhs) if op.is_comparison() => check_comparison(lhs, rhs, context),
        Expr::Binary(lhs, op, rhs) if op.compares_or_combines_array_elements() => {
            let env = context.type_env();
            if type_of(lhs, &env).is_array() || type_of(rhs, &env).is_array() {
                check_comparable_array_values([lhs.as_ref(), rhs.as_ref()].into_iter(), context)
            } else {
                Ok(())
            }
        }
        // Compiled as `lhs >= start AND lhs <= end`.
        Expr::Between {
            lhs, start, end, ..
        } => {
            check_comparison(lhs, start, context)?;
            check_comparison(lhs, end, context)
        }
        Expr::InList { lhs, rhs, .. } => {
            let operands =
                std::iter::once(lhs.as_ref()).chain(rhs.iter().map(|item| item.as_ref()));
            common_type_ordering(operands.map(|expr| (expr, context)))?;
            check_in_list_comparable(lhs, rhs, context)?;
            Ok(())
        }
        // Compiled as `base = when` for each WHEN, and the values of the THENs and
        // the ELSE are the one result.
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base) = base {
                when_then_pairs
                    .iter()
                    .try_for_each(|(when, _)| check_comparison(base, when, context))?;
            }
            let results = when_then_pairs
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(else_expr.as_deref());
            check_comparable_results(results, context)
        }
        Expr::FunctionCall { name, args, .. } => {
            let func = context
                .catalog()
                .resolve_function(name.as_str(), args.len())?;
            let needs_collation = func.as_ref().is_some_and(|func| func.needs_collation());
            if needs_collation {
                check_comparable_results(args.iter().map(|arg| arg.as_ref()), context)?;
                common_type_ordering(args.iter().map(|arg| (arg.as_ref(), context)))?;
            }
            if func
                .as_ref()
                .is_some_and(|func| func.compares_or_combines_array_elements())
            {
                check_comparable_array_values(args.iter().map(|arg| arg.as_ref()), context)?;
            }
            // The result is one of these arguments, so they have one type. A function
            // that needs a collation, such as min and max, was checked above.
            match func.as_ref().map(|func| func.result_type()) {
                Some(ResultType::OneOfTheArguments) if !needs_collation => {
                    check_comparable_results(args.iter().map(|arg| arg.as_ref()), context)?;
                }
                Some(ResultType::OneOfTheIifValues) => {
                    check_comparable_results(iif_values(args).map(|arg| arg.as_ref()), context)?;
                }
                Some(ResultType::OneOfTheFirstAndThirdArguments) => {
                    check_comparable_results(
                        first_and_third_arguments(args).map(|arg| arg.as_ref()),
                        context,
                    )?;
                }
                Some(
                    ResultType::OneOfTheArguments
                    | ResultType::Declared(_)
                    | ResultType::FirstArgument
                    | ResultType::Argument(_)
                    | ResultType::NumberOfTheFirstArgumentsType
                    | ResultType::AbsOfTheFirstArgument
                    | ResultType::RealForARealArgument
                    | ResultType::TextOrBlobLikeTheFirstArgument
                    | ResultType::ElementOfTheFirstArgument
                    | ResultType::Unknown,
                )
                | None => {}
            }
            Ok(())
        }
        // These compare a value with the values of a subquery, whose types are
        // known only once it is planned. Planning it checks the comparison
        // through [in_subquery_collation].
        Expr::InSelect { .. } | Expr::InTable { .. } | Expr::SubqueryResult { .. } => Ok(()),
        // These compare nothing with a collation.
        Expr::Binary(..)
        | Expr::Cast { .. }
        | Expr::Column { .. }
        | Expr::Default
        | Expr::DoublyQualified(..)
        | Expr::Exists(_)
        | Expr::FieldAccess { .. }
        | Expr::FunctionCallStar { .. }
        | Expr::TypedCall { .. }
        | Expr::Id(_)
        | Expr::IsNull(_)
        | Expr::Like { .. }
        | Expr::Literal(_)
        | Expr::TypedConst { .. }
        | Expr::MergedColumn(_)
        | Expr::Name(_)
        | Expr::NotNull(_)
        | Expr::Parenthesized(_)
        | Expr::Qualified(..)
        | Expr::Raise(..)
        | Expr::Register { .. }
        | Expr::AggregateOfEnclosingQuery { .. }
        | Expr::RowId { .. }
        | Expr::Subquery(_)
        | Expr::Unary(..)
        | Expr::Parameter(_) => Ok(()),
        Expr::Typed(_) | Expr::Unresolved(_) => unreachable!(
            "a typed dialect checks its own collations, so this check never sees its nodes"
        ),
        Expr::Array { .. } | Expr::Subscript { .. } => {
            unreachable!("Array and Subscript are desugared into function calls by the parser")
        }
    }
}

/// The check of [check_expr_collation] for `lhs` compared with `rhs`. Row
/// values, as in `(SELECT d, 1) = ('x' COLLATE nocase, 1)`, compare element by
/// element, each pair with its own collation, split as code generation splits
/// them.
fn check_comparison(lhs: &Expr, rhs: &Expr, context: &ExprContext<'_, '_>) -> Result<()> {
    let len = row_value_len(lhs)?.max(row_value_len(rhs)?);
    if len > 1 {
        for idx in 0..len {
            let lhs = row_value_component_expr(lhs, idx)?;
            let rhs = row_value_component_expr(rhs, idx)?;
            check_comparison(&lhs, &rhs, context)?;
        }
        return Ok(());
    }
    check_comparable_exprs(lhs, context, rhs, context)?;
    common_type_ordering([(lhs, context), (rhs, context)])?;
    Ok(())
}

/// Fails when values of `ty` take no COLLATE. As in PostgreSQL, only text
/// types take one: `date`, `uuid` and a type with an integer base don't,
/// `varchar` and a type with a text base do. No array takes one, because
/// arrays compare element by element without a collation, so the COLLATE
/// would be ignored. SQLite's own types all take one.
fn check_type_accepts_collate(ty: &ExprType, schema: &Schema) -> Result<()> {
    let accepts = match ty {
        ExprType::Custom { type_def, .. } => schema.type_accepts_collate(type_def)?,
        ExprType::Array { .. } => false,
        ExprType::Builtin(_) | ExprType::Untyped | ExprType::Null => true,
        // Nothing says the value is text, as in `(d * 2) COLLATE nocase` when no
        // function runs `*` for a date d.
        ExprType::Unknown => false,
        // Checked again once the type is known: `(SELECT d) COLLATE nocase` is
        // checked as a date when it is compiled.
        ExprType::NotKnownYet => true,
        // A COLLATE inside a row value, as in `(1, s COLLATE nocase) = (SELECT
        // 1, 'a')`, applies to one of its values, and that value is checked as
        // the operand of its own COLLATE.
        ExprType::RowValue => true,
        // A record is not text.
        ExprType::Record { .. } => false,
    };
    if accepts {
        return Ok(());
    }
    Err(LimboError::ParseError(format!(
        "collations are not supported by type {ty}"
    )))
}

/// FIXME(pg-catalog): This decides from the stored forms of two types whether they compare, in place of looking up a pg_operator entry for the pair, so it refuses comparisons that PostgreSQL runs: pg_operator has `=` and `<` for date with timestamp and with timestamptz (timestamp with timestamptz is the one pair allowed by [timestamp_compared_with_timestamptz]). A lookup in pg_operator, with pg_cast for implicit coercion, replaces this.
/// The one decision that two values of different custom types do not compare.
/// A domain compares as the type it is declared on, so two domains over one
/// type, or a domain and its base, compare as that type does. After that,
/// two different types compare when neither changes the values it stores (a
/// STRUCT or UNION, a type with ENCODE or a DECODE; varchar(n) and
/// smallint do not), or when their types already have one order in common,
/// as `numeric` and `bigint` do. Any other pair, such as `timestamp` with
/// `timestamptz` or `timestamptz` with `varchar(n)`, is refused, because one
/// stored form is not the other's and no rule converts one into the other, so
/// comparing the stored forms would give wrong answers. Every place that picks
/// the collation of a comparison calls this, so a comparison turned into an
/// index seek, a hash join key or an ephemeral index key is refused like the
/// one compiled as written. A custom type compared with a built-in type or an
/// untyped literal is not checked here.
fn check_comparable(
    a: &ExprType,
    b: &ExprType,
    schema: &Schema,
    dialect: &dyn Dialect,
    allow_timestamp_with_timestamptz: bool,
) -> Result<()> {
    // Two arrays compare element by element, so their elements must compare.
    // PostgreSQL has no array operator for timestamp[] with timestamptz[], so
    // that pair stays refused.
    if let (ExprType::Array { element: x, .. }, ExprType::Array { element: y, .. }) = (a, b) {
        return check_comparable(x, y, schema, dialect, false).map_err(|_| cannot_compare(a, b));
    }
    let (ExprType::Custom { type_def: x, .. }, ExprType::Custom { type_def: y, .. }) = (a, b)
    else {
        return Ok(());
    };
    let (Some(x), Some(y)) = (schema.without_domains(x)?, schema.without_domains(y)?) else {
        return Ok(());
    };
    if allow_timestamp_with_timestamptz && timestamp_compared_with_timestamptz(&x, &y) {
        return Ok(());
    }
    if same_type_def(&x, &y) || x.is_storage_class_type() || y.is_storage_class_type() {
        return Ok(());
    }
    if dialect_casts_to_compare(dialect, &x, &y) {
        return Err(cannot_compare(a, b));
    }
    if !(x.changes_stored_value() || y.changes_stored_value()) {
        return Ok(());
    }
    // The orders of the types themselves, not of their bases: a domain over
    // numeric has the order of numeric, and common_ordering follows domains.
    if common_ordering(&[a.clone(), b.clone()], schema, false)?.is_some() {
        return Ok(());
    }
    Err(cannot_compare(a, b))
}

/// Whether the dialect's operator for comparing values of `x` with values of
/// `y` casts an operand first. The engine compares the stored forms as they
/// are, so a comparison that does not apply the cast gives a wrong answer.
fn dialect_casts_to_compare(dialect: &dyn Dialect, x: &TypeDef, y: &TypeDef) -> bool {
    let operand = |ty: &TypeDef| {
        OperandType::Registered(crate::ast::Type {
            namespace: None,
            name: ty.stored_name().to_string(),
            size: None,
            array_dimensions: 0,
        })
    };
    let choice = dialect.choose_operator("=", &|| vec![operand(x), operand(y)]);
    matches!(choice, Ok(OperatorChoice::Chosen(chosen)) if chosen.cast_operands.contains(&true))
}

/// FIXME(pg-catalog): HACK. This hand-written pair stands in for pg_operator's
/// comparison operators of timestamp with timestamptz and for pg_cast's
/// implicit cast of timestamp to timestamptz. It is correct ONLY because both
/// types store the same number of microseconds and the session time zone is
/// always UTC, so the stored numbers compare as PostgreSQL's values do. It becomes WRONG as
/// soon as a session time zone other than UTC exists (a SET TIME ZONE, or a
/// TimeZone setting): then a timestamp must be read in that zone before it is
/// compared. It covers comparisons of the two scalar types only ([check_comparable] with
/// `allow_timestamp_with_timestamptz`; arrays of them stay refused): a CASE, coalesce or UNION of the two stays refused, since
/// PostgreSQL's result is a timestamptz, which we would print without `+00`.
/// Delete it when pg_operator and pg_cast are vendored.
fn timestamp_compared_with_timestamptz(x: &TypeDef, y: &TypeDef) -> bool {
    let is = |ty: &TypeDef, name: &str| ty.stored_name().eq_ignore_ascii_case(name);
    (is(x, "timestamp") && is(y, "timestamptz")) || (is(x, "timestamptz") && is(y, "timestamp"))
}

/// The errors of [refuse_timestamp_timestamptz_comparison_in_schema_expr], as
/// PostgreSQL words them. The PostgreSQL frontend reports them as 42P17.
///
/// FIXME(pg-catalog): HACK. Delete together with [timestamp_compared_with_timestamptz].
pub const GENERATION_EXPRESSION_NOT_IMMUTABLE: &str = "generation expression is not immutable";
pub const INDEX_EXPRESSION_NOT_IMMUTABLE: &str =
    "functions in index expression must be marked IMMUTABLE";
pub const INDEX_PREDICATE_NOT_IMMUTABLE: &str =
    "functions in index predicate must be marked IMMUTABLE";

/// Fails when `expr` compares a timestamp with a timestamptz. `expr` is a bound
/// generated column, index expression or partial index WHERE of `table`, as
/// `kind` says. PostgreSQL refuses the comparison there, because its comparison
/// functions of the two types are STABLE and such an expression must be
/// IMMUTABLE. CHECK and policy expressions are not checked, since PostgreSQL
/// allows the comparison in them. Does nothing when the dialect does not allow
/// the comparison, as it is refused everywhere then.
///
/// FIXME(pg-catalog): HACK. This stands in for pg_proc.provolatile of the
/// comparison functions of timestamp with timestamptz. Delete it together with
/// [timestamp_compared_with_timestamptz].
///
/// The binder of schema expressions calls this for a generated column, so
/// each statement that binds one does the check. CREATE INDEX calls it for
/// its expressions after it binds the names of all of them, because PostgreSQL
/// reports an unknown name in one of them first.
pub(super) fn refuse_timestamp_timestamptz_comparison_in_schema_expr(
    expr: &Expr,
    table: &crate::schema::BTreeTable,
    kind: crate::translate::expr::SelfReference,
    resolver: &Resolver,
) -> Result<()> {
    use crate::translate::expr::SelfReference;
    let message = match kind {
        SelfReference::GeneratedColumn => GENERATION_EXPRESSION_NOT_IMMUTABLE,
        SelfReference::IndexExpression => INDEX_EXPRESSION_NOT_IMMUTABLE,
        SelfReference::PartialIndexWhere => INDEX_PREDICATE_NOT_IMMUTABLE,
        SelfReference::Check | SelfReference::RowSecurityPolicy => return Ok(()),
    };
    if !resolver
        .catalog
        .dialect
        .compares_timestamp_with_timestamptz()
    {
        return Ok(());
    }
    // The comparisons of `expr` are checked as the translator checks them
    // (CASE operands, row values, BETWEEN, IN), once with the comparison of a
    // timestamp with a timestamptz refused and once as the dialect allows it.
    // It is the mixed comparison that is refused when the first fails and
    // the second passes. Other errors are the translator's to report.
    let refusing = ExprContext::over_schema_table(table, resolver, true);
    let allowing = ExprContext::over_schema_table(table, resolver, false);
    crate::translate::expr::walk_expr(expr, &mut |e: &Expr| {
        if check_expr_collation(e, &refusing).is_err() && check_expr_collation(e, &allowing).is_ok()
        {
            return Err(LimboError::ParseError(message.to_string()));
        }
        Ok(crate::translate::expr::WalkControl::Continue)
    })?;
    Ok(())
}

/// Calls the dialect's check that `expr`, a schema expression of kind `kind`, is immutable.
/// CREATE INDEX calls this after it binds all its expressions, because PostgreSQL reports an
/// unknown column first: `CREATE INDEX ON t ((random() + a)) WHERE nosuch > 0`.
pub(super) fn check_schema_expr_is_immutable(
    expr: &Expr,
    kind: crate::translate::expr::SelfReference,
    resolver: &Resolver,
) -> Result<()> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_schema_expression_is_immutable(kind, &|| {
            crate::translate::expr::expr_is_nondeterministic(expr, resolver)
        })
}

/// [check_comparable] for the types of `lhs` and `rhs`.
fn check_comparable_exprs(
    lhs: &Expr,
    lhs_context: &ExprContext<'_, '_>,
    rhs: &Expr,
    rhs_context: &ExprContext<'_, '_>,
) -> Result<()> {
    check_comparable(
        &type_of(lhs, &lhs_context.type_env()),
        &type_of(rhs, &rhs_context.type_env()),
        lhs_context.schema(),
        lhs_context.catalog().dialect.as_ref(),
        lhs_context.compares_timestamp_with_timestamptz(),
    )
}

/// [check_comparable] for `lhs` compared with each item of `x IN (items)`.
fn check_in_list_comparable(
    lhs: &Expr,
    items: &[Box<Expr>],
    context: &ExprContext<'_, '_>,
) -> Result<()> {
    let env = context.type_env();
    let lhs_type = type_of(lhs, &env);
    items.iter().try_for_each(|item| {
        check_comparable(
            &lhs_type,
            &type_of(item, &env),
            context.schema(),
            context.catalog().dialect.as_ref(),
            context.compares_timestamp_with_timestamptz(),
        )
    })
}

/// [check_comparable] for every pair of `exprs`, which are compared with each
/// other (`min`, `nullif`) or are the possible results of one expression
/// (CASE, `coalesce`), so they have one type.
pub(super) fn check_comparable_results<'a>(
    exprs: impl Iterator<Item = &'a Expr>,
    context: &ExprContext<'_, '_>,
) -> Result<()> {
    let env = context.type_env();
    check_comparable_types(
        context.catalog().dialect.as_ref(),
        exprs.map(|expr| (type_of(expr, &env), context.schema())),
    )
}

/// [check_comparable] for every pair of the values of `args`, the arguments
/// of a function or operator that compares or combines array elements: the
/// value of an array argument is its element. Arguments that are not values,
/// such as the index of `array_set_element(a, 1, x)`, have built-in types,
/// which compare with any type.
fn check_comparable_array_values<'a>(
    args: impl Iterator<Item = &'a Expr>,
    context: &ExprContext<'_, '_>,
) -> Result<()> {
    let env = context.type_env();
    check_comparable_types(
        context.catalog().dialect.as_ref(),
        args.map(|arg| {
            let value_type = match type_of(arg, &env) {
                ExprType::Array { element, .. } => *element,
                ty => ty,
            };
            (value_type, context.schema())
        }),
    )
}

/// [check_comparable] for every pair of `types`. This is the one place that
/// checks the types a result is made of: [first_collation] calls it for the
/// column of a compound SELECT or recursive CTE, and the check of an
/// expression calls it for the arms of a CASE and the arguments of a function
/// that returns one of them.
fn check_comparable_types<'s>(
    dialect: &dyn Dialect,
    types: impl Iterator<Item = (ExprType, &'s Schema)>,
) -> Result<()> {
    // Different custom types are few, so keep one type of each name.
    let mut seen: SmallVec<[ExprType; 2]> = SmallVec::new();
    for (ty, schema) in types {
        // An array is checked against arrays through its element type.
        let Some(type_def) = custom_type_of(&ty) else {
            continue;
        };
        let is_new = seen.iter().all(|other| {
            std::mem::discriminant(other) != std::mem::discriminant(&ty)
                || custom_type_of(other).is_none_or(|other| !same_type_def(other, type_def))
        });
        if !is_new {
            continue;
        }
        for other in &seen {
            check_comparable(other, &ty, schema, dialect, false)?;
        }
        seen.push(ty);
    }
    Ok(())
}

/// The custom type of `ty`, or of the elements of an array of it.
fn custom_type_of(ty: &ExprType) -> Option<&Arc<TypeDef>> {
    match ty {
        ExprType::Custom { type_def, .. } => Some(type_def),
        ExprType::Array { element, .. } => custom_type_of(element),
        _ => None,
    }
}

fn cannot_compare(a: &ExprType, b: &ExprType) -> LimboError {
    LimboError::ParseError(format!("cannot compare type {a} with type {b}"))
}

/// The order a value brings to a comparison with other values.
#[derive(Clone)]
enum OperandOrder {
    /// The value's type has no order.
    None,
    Type(TypeOrdering),
    /// An array whose element type nothing declares, such as `ARRAY[x]` over a
    /// column without a type. It compares with the order of the other values'
    /// array type, or as an array of numbers when there is none.
    ArrayOfUnknownElements,
}

/// The order a value of type `ty` brings to a comparison. `has_collate` says
/// whether a COLLATE applies to the compared values; it is an error when `ty`
/// takes none.
fn operand_order(ty: &ExprType, schema: &Schema, has_collate: bool) -> Result<OperandOrder> {
    if has_collate {
        check_type_accepts_collate(ty, schema)?;
    }
    if ty.is_array_of_unknown_elements() {
        return Ok(OperandOrder::ArrayOfUnknownElements);
    }
    Ok(match type_ordering(ty, schema) {
        // The values compare in the type's order, which no COLLATE changes, so
        // a COLLATE here would be ignored.
        Some(_) if has_collate => {
            return Err(LimboError::ParseError(format!(
                "collations are not supported by type {ty}"
            )))
        }
        Some(ordering) => OperandOrder::Type(ordering),
        None => OperandOrder::None,
    })
}

/// The collation of one expression, or None when it has none (SQLite's
/// `sqlite3ExprCollSeq`). A column has its declared collation, BINARY when it
/// declares none, and so do a register and a parameter that stand for a column
/// (rewritten column references, a trigger's NEW.x and OLD.x). A value an index
/// method provides in place of an expression it computes has none. CAST and unary `+` pass on the collation of their operand. A
/// row value has the collation of its first element. Any other expression has
/// the collation of its leftmost COLLATE operator, or none when it contains no
/// COLLATE operator.
fn expr_collation_if_any(
    expr: &Expr,
    metadata: &impl ExprProperties,
    catalog: &CatalogContext<'_>,
) -> Result<Option<TextCollation>> {
    match expr {
        Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } => metadata.column_collation(*table, *column),
        Expr::RowId {
            database: _database,
            table: _table,
        } => Ok(None),
        Expr::Register {
            register,
            custom_type: _custom_type,
        } => Ok(metadata.register_collation(*register)),
        Expr::Parameter(parameter) => parameter
            .collation()
            .map(|name| catalog.resolve_collation(name))
            .transpose(),
        Expr::MergedColumn(columns) => {
            let first_column = columns
                .first()
                .expect("a merged column must have at least two source columns");
            expr_collation_if_any(first_column, metadata, catalog)
        }
        Expr::Cast { expr, .. } | Expr::Unary(UnaryOperator::Positive, expr) => {
            expr_collation_if_any(expr, metadata, catalog)
        }
        Expr::Parenthesized(exprs) => {
            let first = exprs.first().expect("parentheses must hold an expression");
            expr_collation_if_any(first, metadata, catalog)
        }
        Expr::Collate(_, name) => Ok(Some(catalog.resolve_collation(name.as_str())?)),
        _ => {
            let mut operand_with_collate = None;
            for_each_operand(expr, &mut |operand| {
                if operand_with_collate.is_none() && has_collate_operator(operand) {
                    operand_with_collate = Some(operand);
                }
            });
            match operand_with_collate {
                Some(operand) => expr_collation_if_any(operand, metadata, catalog),
                None => Ok(None),
            }
        }
    }
}

/// A column has its declared collation, BINARY when it declares none. A rowid
/// alias (INTEGER PRIMARY KEY) is the rowid and has none, as in SQLite.
pub(super) fn column_collation(column: &crate::schema::Column) -> Option<TextCollation> {
    (!column.is_rowid_alias()).then(|| column.text_collation().unwrap_or(TextCollation::Binary))
}

/// Whether [expr_collation_if_any] can give the expression a collation. A
/// column reference counts, bound or not, because a column without a
/// declared collation still has BINARY.
pub(crate) fn can_have_collation(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. }
        | Expr::Id(_)
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::DoublyQualified(..)
        | Expr::Register { .. }
        | Expr::MergedColumn(_) => true,
        Expr::Parameter(parameter) => parameter.collation().is_some(),
        Expr::Cast { expr, .. } | Expr::Unary(UnaryOperator::Positive, expr) => {
            can_have_collation(expr)
        }
        Expr::Parenthesized(exprs) => exprs.first().is_some_and(|e| can_have_collation(e)),
        _ => has_collate_operator(expr),
    }
}

/// Whether the expression contains a COLLATE operator outside of a subquery
/// (SQLite's `EP_Collate` flag).
fn has_collate_operator(expr: &Expr) -> bool {
    if matches!(expr, Expr::Collate(..)) {
        return true;
    }
    let mut found = false;
    for_each_operand(expr, &mut |operand| {
        found = found || has_collate_operator(operand);
    });
    found
}

/// Calls `f` on the operands of `expr` that pass a COLLATE operator up to
/// `expr`, in the order SQLite searches them for one. Subqueries pass nothing
/// up, and the pattern of LIKE comes before its subject because SQLite
/// evaluates `x LIKE y` as `like(y, x)`.
fn for_each_operand<'a>(expr: &'a Expr, f: &mut impl FnMut(&'a Expr)) {
    match expr {
        Expr::Binary(lhs, _, rhs) => {
            f(lhs);
            f(rhs);
        }
        Expr::Between {
            lhs, start, end, ..
        } => {
            f(lhs);
            f(start);
            f(end);
        }
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base) = base {
                f(base);
            }
            for (when, then) in when_then_pairs {
                f(when);
                f(then);
            }
            if let Some(else_expr) = else_expr {
                f(else_expr);
            }
        }
        Expr::Cast { expr, .. }
        | Expr::Collate(expr, _)
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Unary(_, expr) => f(expr),
        Expr::FieldAccess { base, .. } => f(base),
        Expr::Typed(_) | Expr::Unresolved(_) => {
            crate::translate::expr::panic_sqlite_rule_on_typed_node("collation rules", expr.into())
        }
        Expr::FunctionCall { args, .. } | Expr::TypedCall { args, .. } => {
            args.iter().for_each(|arg| f(arg))
        }
        Expr::AggregateOfEnclosingQuery { call, .. } => f(call),
        Expr::InList { lhs, rhs, .. } => {
            f(lhs);
            rhs.iter().for_each(|item| f(item));
        }
        Expr::InSelect { lhs, .. } | Expr::InTable { lhs, .. } => f(lhs),
        Expr::SubqueryResult { lhs, .. } => {
            if let Some(lhs) = lhs {
                f(lhs);
            }
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            f(rhs);
            f(lhs);
            if let Some(escape) = escape {
                f(escape);
            }
        }
        Expr::Parenthesized(exprs) | Expr::Array { elements: exprs } => {
            exprs.iter().for_each(|expr| f(expr))
        }
        Expr::Subscript { base, index } => {
            f(base);
            f(index);
        }
        Expr::Raise(_, message) => {
            if let Some(message) = message {
                f(message);
            }
        }
        Expr::MergedColumn(_)
        | Expr::Column { .. }
        | Expr::RowId { .. }
        | Expr::Register { .. }
        | Expr::DoublyQualified(..)
        | Expr::Exists(_)
        | Expr::FunctionCallStar { .. }
        | Expr::Id(_)
        | Expr::Literal(_)
        | Expr::TypedConst { .. }
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::Subquery(_)
        | Expr::Parameter(_)
        | Expr::Default => {}
    }
}

#[cfg(test)]
mod tests {
    use crate::alloc::vec;
    use crate::namespace::NamespaceRef;
    use crate::{sync::Arc, MAIN_DB_ID};

    use crate::ast::{Literal, Name, Operator, TableInternalId, UnaryOperator};

    use crate::{
        schema::{BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Table, Type},
        translate::plan::{ColumnUsedMask, IterationDirection, JoinedTable, Operation, Scan},
        translate::{emitter::Resolver, expr_context::TableMetadata, plan::TableReferences},
    };

    use super::*;

    #[test]
    fn test_locale_collation_names() {
        assert!(matches!(
            TextCollation::new("fr-FR").unwrap(),
            TextCollation::Locale(_)
        ));
        assert!(matches!(
            TextCollation::new("es-u-co-trad").unwrap(),
            TextCollation::Locale(_)
        ));
        assert!(matches!(
            TextCollation::new("en-u-kf-upper").unwrap(),
            TextCollation::Locale(_)
        ));
        assert!(matches!(
            TextCollation::new("en-US-u-kf-upper").unwrap(),
            TextCollation::Locale(_)
        ));
        assert!(TextCollation::new("compile_options").is_err());
    }

    #[test]
    fn test_locale_collation_compare() {
        let traditional_spanish = TextCollation::new("es-u-co-trad").unwrap();
        assert_eq!(
            traditional_spanish.compare_strings("pollo", "polvo"),
            Ordering::Greater
        );

        let upper_first = TextCollation::new("en-u-kf-upper").unwrap();
        assert_eq!(upper_first.compare_strings("A", "a"), Ordering::Less);

        let upper_first_us = TextCollation::new("en-US-u-kf-upper").unwrap();
        assert_eq!(upper_first_us.compare_strings("A", "a"), Ordering::Less);
    }

    #[test]
    fn expr_collation_single_table_single_column() {
        // A plain column has its declared collation, BINARY when it declares none.
        for collation in [
            None,
            Some(TextCollation::Binary),
            Some(TextCollation::NoCase),
            Some(TextCollation::Rtrim),
        ] {
            let table_references =
                get_table_references_single_table_single_column_with_collation(collation);
            let expr = Expr::Column {
                database: None,
                table: TableInternalId::from(1),
                column: 0,
                is_rowid_alias: false,
            };
            let collseq = expr_collation_if_any(
                &expr,
                &TableMetadata::new(Some(&table_references)),
                &Resolver::empty_for_tests().catalog,
            )
            .unwrap();
            assert_eq!(collseq, Some(collation.unwrap_or(TextCollation::Binary)));
        }
    }

    #[test]
    fn expr_collation_single_table_single_column_with_collate() {
        let table_references = get_table_references_single_table_single_column_with_collation(
            Some(TextCollation::Binary),
        );
        // col COLLATE RTRIM, col COLLATE NOCASE, col COLLATE BINARY
        for collation in ["RTRIM", "NOCASE", "BINARY"] {
            let expected_collation = TextCollation::new(collation).unwrap();
            let expr = Expr::Collate(
                Box::new(Expr::Column {
                    database: None,
                    table: TableInternalId::from(1),
                    column: 0,
                    is_rowid_alias: false,
                }),
                Name::exact(collation.to_string()),
            );
            let collseq = expr_collation_if_any(
                &expr,
                &TableMetadata::new(Some(&table_references)),
                &Resolver::empty_for_tests().catalog,
            )
            .unwrap();
            assert_eq!(collseq, Some(expected_collation));
        }
    }

    #[test]
    fn expr_collation_multiple_collate_leftmost_wins() {
        let table_references = get_table_references_single_table_single_column_with_collation(
            Some(TextCollation::Binary),
        );
        // (col COLLATE NOCASE) COLLATE RTRIM -- RTRIM wins as it is the leftmost AST node with a COLLATE
        let inner = Expr::Collate(
            Box::new(Expr::Column {
                database: None,
                table: TableInternalId::from(1),
                column: 0,
                is_rowid_alias: false,
            }),
            Name::exact("NOCASE".to_string()),
        );
        let expr = Expr::Collate(
            Box::new(Expr::Parenthesized(std::vec![Box::new(inner)])),
            Name::exact("RTRIM".to_string()),
        );
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, Some(TextCollation::Rtrim));
    }

    #[test]
    fn expr_collation_unary_plus_and_cast_still_column() {
        let table_references = get_table_references_single_table_single_column_with_collation(
            Some(TextCollation::NoCase),
        );
        // Unary plus on column
        let expr_plus = Expr::unary(
            UnaryOperator::Positive,
            Expr::Column {
                database: None,
                table: TableInternalId::from(1),
                column: 0,
                is_rowid_alias: false,
            },
        );
        let collseq_plus = expr_collation_if_any(
            &expr_plus,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq_plus, Some(TextCollation::NoCase));

        // CAST(column AS TEXT)
        let cast_ty = Some(crate::ast::Type {
            namespace: None,
            name: "TEXT".to_string(),
            size: None,
            array_dimensions: 0,
        });
        let expr_cast = Expr::cast(
            Expr::Column {
                database: None,
                table: TableInternalId::from(1),
                column: 0,
                is_rowid_alias: false,
            },
            cast_ty,
        );
        let collseq_cast = expr_collation_if_any(
            &expr_cast,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq_cast, Some(TextCollation::NoCase));
    }

    #[test]
    fn expr_collation_explicit_collate_anywhere_in_operand() {
        let table_references = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            None,
        );
        // RTRIM wins because it's an explicit COLLATE even though it appears on the right side of the expression
        let lhs = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let rhs = Expr::Parenthesized(std::vec![Box::new(Expr::Collate(
            Box::new(Expr::Literal(Literal::String("x".to_string()))),
            Name::exact("RTRIM".to_string()),
        ))]);
        let expr = Expr::binary(lhs, Operator::Add, rhs);
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, Some(TextCollation::Rtrim));
    }

    #[test]
    fn expr_collation_column_plus_column_has_none() {
        let table_references = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            Some(TextCollation::Rtrim),
        );
        // col1 + col2 has no collation: as in SQLite, an operator only passes on a
        // collation from an operand that contains an explicit COLLATE.
        let lhs = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let rhs = Expr::Column {
            database: None,
            table: TableInternalId::from(2),
            column: 0,
            is_rowid_alias: false,
        };
        let expr = Expr::binary(lhs, Operator::Add, rhs);
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, None);
    }

    #[test]
    fn expr_collation_collate_vs_collate_leftside_expr_wins() {
        let table_references = TableReferences::new_empty();
        // (x COLLATE NOCASE) + (y COLLATE RTRIM) -- NOCASE wins since it's on the left side
        let lhs = Expr::Collate(
            Box::new(Expr::Literal(Literal::String("x".to_string()))),
            Name::exact("NOCASE".to_string()),
        );
        let rhs = Expr::Collate(
            Box::new(Expr::Literal(Literal::String("y".to_string()))),
            Name::exact("RTRIM".to_string()),
        );
        let expr = Expr::binary(lhs, Operator::Add, rhs);
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, Some(TextCollation::NoCase));
    }

    #[test]
    fn expr_collation_default_binary_when_no_collate_or_column() {
        let table_references = TableReferences::new_empty();
        let expr = Expr::Literal(Literal::String("abc".to_string()));
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, None);
    }

    #[test]
    fn expr_collation_rowid_has_none_even_with_declared_collation() {
        let table_references = get_table_references_single_table_rowid_alias_with_collation(Some(
            TextCollation::NoCase,
        ));
        let expr = Expr::RowId {
            database: None,
            table: TableInternalId::from(1),
        };
        // As in SQLite, the rowid has no collation even when its INTEGER PRIMARY KEY
        // alias declares one.
        let collseq = expr_collation_if_any(
            &expr,
            &TableMetadata::new(Some(&table_references)),
            &Resolver::empty_for_tests().catalog,
        )
        .unwrap();
        assert_eq!(collseq, None);
    }

    #[test]
    fn comparison_collation_nocase_column_vs_binary_default() {
        // LHS has NOCASE column, RHS has no collation → NOCASE
        let table_refs = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            None,
        );
        let lhs = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let rhs = Expr::Column {
            database: None,
            table: TableInternalId::from(2),
            column: 0,
            is_rowid_alias: false,
        };
        assert_eq!(
            comparison_collation(
                &lhs,
                &rhs,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::NOCASE
        );
        // Swapped: the LHS column is still a column, so its default BINARY
        // collation wins over the NOCASE column on the RHS.
        assert_eq!(
            comparison_collation(
                &rhs,
                &lhs,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::BINARY
        );
    }

    #[test]
    fn comparison_collation_function_hides_column_collation() {
        // A column inside a function call is not a column operand, so the
        // NOCASE column on the other side supplies the collation.
        let table_refs = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            None,
        );
        let nocase_column = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let function_of_binary_column = Expr::FunctionCall {
            name: Name::exact("lower".to_string()),
            distinctness: None,
            args: std::vec![Box::new(Expr::Column {
                database: None,
                table: TableInternalId::from(2),
                column: 0,
                is_rowid_alias: false,
            })],
            order_by: std::vec![],
            within_group: std::vec![],
            filter_over: crate::ast::FunctionTail {
                filter_clause: None,
                over_clause: None,
            },
            schema_expr: Default::default(),
        };
        assert_eq!(
            comparison_collation(
                &function_of_binary_column,
                &nocase_column,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::NOCASE
        );
    }

    #[test]
    fn comparison_collation_uplus_and_parens_keep_column_collation() {
        // "+column" and "(column)" still count as columns, so the BINARY
        // column on the LHS wins over the NOCASE column on the RHS.
        let table_refs = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            None,
        );
        let nocase_column = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let wrapped_binary_column = Expr::Unary(
            UnaryOperator::Positive,
            Box::new(Expr::Parenthesized(std::vec![Box::new(Expr::Column {
                database: None,
                table: TableInternalId::from(2),
                column: 0,
                is_rowid_alias: false,
            })])),
        );
        assert_eq!(
            comparison_collation(
                &wrapped_binary_column,
                &nocase_column,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::BINARY
        );
    }

    #[test]
    fn comparison_collation_explicit_beats_column() {
        // LHS column is NOCASE, but RHS has explicit RTRIM → RTRIM wins
        let table_refs = get_table_references_two_tables_single_column_with_collations(
            Some(TextCollation::NoCase),
            None,
        );
        let lhs = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let rhs = Expr::Collate(
            Box::new(Expr::Column {
                database: None,
                table: TableInternalId::from(2),
                column: 0,
                is_rowid_alias: false,
            }),
            Name::exact("RTRIM".to_string()),
        );
        assert_eq!(
            comparison_collation(
                &lhs,
                &rhs,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::RTRIM
        );
    }

    #[test]
    fn comparison_collation_both_default_is_binary() {
        let table_refs = get_table_references_two_tables_single_column_with_collations(None, None);
        let lhs = Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let rhs = Expr::Column {
            database: None,
            table: TableInternalId::from(2),
            column: 0,
            is_rowid_alias: false,
        };
        assert_eq!(
            comparison_collation(
                &lhs,
                &rhs,
                &ExprContext::new(Some(&table_refs), &Resolver::empty_for_tests())
            )
            .unwrap(),
            CollationSeq::BINARY
        );
    }

    // Helpers //

    fn get_table_references_single_table_single_column_with_collation(
        collation: Option<TextCollation>,
    ) -> TableReferences {
        let mut table_references = TableReferences::new_empty();
        let columns = vec![Column::new(
            "foo".to_string(),
            "text".to_string(),
            None,
            None,
            Type::Text,
            collation,
            ColDef::default(),
        )];
        let table = Table::BTree(Arc::new(BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            0,
            "foo".to_string(),
            vec![],
            columns,
            BTreeCharacteristics::empty(),
            vec![],
            vec![],
            vec![],
            None,
        )));
        table_references.add_joined_table(JoinedTable {
            op: Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            identifier: "foo".into(),
            has_alias: false,
            internal_id: TableInternalId::from(1),
            join_info: None,
            table,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
        });

        table_references
    }

    fn get_table_references_two_tables_single_column_with_collations(
        left: Option<TextCollation>,
        right: Option<TextCollation>,
    ) -> TableReferences {
        let mut table_references = TableReferences::new_empty();
        // Left table t1(id=1)
        let columns = vec![Column::new(
            "a".to_string(),
            "text".to_string(),
            None,
            None,
            Type::Text,
            left,
            ColDef::default(),
        )];
        table_references.add_joined_table(JoinedTable {
            op: Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            identifier: "t1".into(),
            has_alias: false,
            internal_id: TableInternalId::from(1),
            join_info: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            table: Table::BTree(Arc::new(BTreeTable::new(
                crate::schema::ident::SqliteIdentRules::get(),
                0,
                "t1".to_string(),
                vec![],
                columns,
                BTreeCharacteristics::HAS_ROWID,
                vec![],
                vec![],
                vec![],
                None,
            ))),
            indexed: None,
        });
        // Right table t2(id=2)
        let columns = vec![Column::new(
            "b".to_string(),
            "text".to_string(),
            None,
            None,
            Type::Text,
            right,
            ColDef::default(),
        )];
        table_references.add_joined_table(JoinedTable {
            op: Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            identifier: "t2".into(),
            has_alias: false,
            internal_id: TableInternalId::from(2),
            join_info: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            table: Table::BTree(Arc::new(BTreeTable::new(
                crate::schema::ident::SqliteIdentRules::get(),
                0,
                "t2".to_string(),
                vec![],
                columns,
                BTreeCharacteristics::HAS_ROWID,
                vec![],
                vec![],
                vec![],
                None,
            ))),
            indexed: None,
        });
        table_references
    }

    fn get_table_references_single_table_rowid_alias_with_collation(
        collation: Option<TextCollation>,
    ) -> TableReferences {
        use crate::ast::SortOrder;
        let mut table_references = TableReferences::new_empty();
        let columns = vec![Column::new(
            "id".to_string(),
            "INTEGER".to_string(),
            None,
            None,
            Type::Integer,
            collation,
            ColDef {
                flags: ColDefFlags::PrimaryKey | ColDefFlags::RowIdAlias | ColDefFlags::Unique,
                ..Default::default()
            },
        )];
        table_references.add_joined_table(JoinedTable {
            op: Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            identifier: "bar".into(),
            has_alias: false,
            internal_id: TableInternalId::from(1),
            join_info: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
            table: Table::BTree(Arc::new(BTreeTable::new(
                crate::schema::ident::SqliteIdentRules::get(),
                0,
                "bar".to_string(),
                vec![("id".to_string(), SortOrder::Asc)],
                columns,
                BTreeCharacteristics::HAS_ROWID,
                vec![],
                vec![],
                vec![],
                None,
            ))),
        });
        table_references
    }

    #[test]
    fn test_collation_eq_and_hash_agree_with_compare_across_all_value_pairs() {
        // Given an adversarial corpus of SQLite values across all types, float/int edges, NaNs, collations, and NULs
        use crate::Value;
        use std::collections::hash_map::DefaultHasher;
        let values = [
            Value::Null,
            Value::from_i64(0),
            Value::from_f64(0.0),
            Value::from_f64(-0.0),
            Value::from_i64(1),
            Value::from_f64(1.0),
            Value::from_i64(-1),
            Value::from_f64(-1.0),
            Value::from_i64(1i64 << 53),
            Value::from_f64((1i64 << 53) as f64),
            Value::from_i64((1i64 << 53) + 1),
            Value::from_i64(i64::MIN),
            Value::from_f64(i64::MIN as f64),
            Value::from_i64(i64::MIN + 1),
            Value::from_i64(i64::MAX - 1024),
            Value::from_f64((i64::MAX - 1024) as f64),
            Value::from_i64(i64::MAX),
            Value::from_f64(i64::MAX as f64),
            Value::from_f64(f64::INFINITY),
            Value::from_f64(f64::NEG_INFINITY),
            Value::from_f64(f64::from_bits(0x7ff8_0000_0000_0000)),
            Value::from_f64(f64::from_bits(0xfff8_0000_0000_0001)),
            Value::build_text(""),
            Value::build_text("   "),
            Value::build_text("abc"),
            Value::build_text("ABC"),
            Value::build_text("abc  "),
            Value::build_text("ABC  "),
            Value::build_text("aB\0xyz"),
            Value::build_text("Ab\0QQQ"),
            Value::build_text("aB\0xyzz"),
            Value::build_text("Ä"),
            Value::build_text("ä"),
            Value::from_slice(&[]).unwrap(),
            Value::from_slice(&[0, 1, 2]).unwrap(),
            Value::from_slice(b"abc").unwrap(),
        ];
        let hash_of = |collation: &CollationSeq, v: ValueRef| {
            let mut hasher = DefaultHasher::new();
            collation.hash_value(v, &mut hasher);
            hasher.finish()
        };

        // When comparing every pair of values under BINARY, NOCASE, and RTRIM
        for collation in [
            CollationSeq::BINARY,
            CollationSeq::NOCASE,
            CollationSeq::RTRIM,
        ] {
            for a in &values {
                for b in &values {
                    let eq = collation.values_equal(a.as_ref(), b.as_ref());
                    let cmp_eq = collation.compare(a.as_ref(), b.as_ref()).is_eq();

                    // Then CollationSeq::values_equal matches compare().is_eq() and equal values always share a hash
                    assert_eq!(eq, cmp_eq, "collation={collation:?} a={a:?} b={b:?}");
                    if eq {
                        assert_eq!(
                            hash_of(&collation, a.as_ref()),
                            hash_of(&collation, b.as_ref()),
                            "equal values must hash identically: collation={collation:?} a={a:?} b={b:?}"
                        );
                    }
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    struct ArbCollateValue(crate::types::Value);

    impl quickcheck::Arbitrary for ArbCollateValue {
        fn arbitrary(g: &mut quickcheck::Gen) -> Self {
            use crate::types::Value;
            let tag = u8::arbitrary(g) % 8;
            let val = match tag {
                0 => Value::Null,
                1 => {
                    const INT_EDGES: [i64; 10] = [
                        0,
                        1,
                        -1,
                        1i64 << 53,
                        (1i64 << 53) + 1,
                        i64::MIN,
                        i64::MIN + 1,
                        i64::MAX - 1024,
                        i64::MAX - 1,
                        i64::MAX,
                    ];
                    Value::from_i64(*g.choose(&INT_EDGES).unwrap())
                }
                2 => Value::from_i64(i64::arbitrary(g)),
                3 => {
                    const FLOAT_EDGES: [f64; 10] = [
                        0.0,
                        -0.0,
                        1.0,
                        -1.0,
                        (1i64 << 53) as f64,
                        i64::MIN as f64,
                        i64::MAX as f64,
                        f64::INFINITY,
                        f64::NEG_INFINITY,
                        f64::NAN,
                    ];
                    Value::from_f64(*g.choose(&FLOAT_EDGES).unwrap())
                }
                4..=6 => {
                    let len = match u8::arbitrary(g) % 4 {
                        0 => usize::arbitrary(g) % 24,
                        1 => 56 + (usize::arbitrary(g) % 16),
                        2 => 120 + (usize::arbitrary(g) % 24),
                        _ => usize::arbitrary(g) % 200,
                    };
                    let mut s = String::with_capacity(len);
                    for _ in 0..len {
                        let b = u8::arbitrary(g);
                        s.push(match b % 6 {
                            0 => '\0',
                            1 => ' ',
                            2 => (b'a' + (b % 26)) as char,
                            3 => (b'A' + (b % 26)) as char,
                            4 => 'Ä',
                            _ => 'ä',
                        });
                    }
                    Value::build_text(s)
                }
                _ => {
                    let len = usize::arbitrary(g) % 32;
                    let mut bytes = std::vec::Vec::with_capacity(len);
                    for _ in 0..len {
                        bytes.push(u8::arbitrary(g));
                    }
                    Value::from_slice(&bytes).unwrap()
                }
            };
            Self(val)
        }
    }

    #[quickcheck_macros::quickcheck]
    fn prop_collation_hash_agrees_with_compare(a: ArbCollateValue, b: ArbCollateValue) -> bool {
        // Given two arbitrary SQLite values spanning int/float edges, NaNs, blobs, NULs, spaces, and UTF-8
        use rapidhash::fast::RapidHasher;
        use std::collections::hash_map::DefaultHasher;
        let hash_default = |c: &CollationSeq, v: ValueRef| {
            let mut h = DefaultHasher::new();
            c.hash_value(v, &mut h);
            h.finish()
        };
        let hash_rapid = |c: &CollationSeq, v: ValueRef| {
            let mut h = RapidHasher::new(0x1234_5678_9abc_def0);
            c.hash_value(v, &mut h);
            h.finish()
        };

        // When checking equality and hashing under BINARY, NOCASE, and RTRIM
        for collation in [
            CollationSeq::BINARY,
            CollationSeq::NOCASE,
            CollationSeq::RTRIM,
        ] {
            let eq_ab = collation.values_equal(a.0.as_ref(), b.0.as_ref());
            let eq_ba = collation.values_equal(b.0.as_ref(), a.0.as_ref());
            let cmp_eq = collation.compare(a.0.as_ref(), b.0.as_ref()).is_eq();

            // Then values_equal matches compare().is_eq(), is symmetric, and equal values hash identically on both hashers
            if eq_ab != cmp_eq || eq_ab != eq_ba {
                return false;
            }
            if eq_ab
                && (hash_default(&collation, a.0.as_ref())
                    != hash_default(&collation, b.0.as_ref())
                    || hash_rapid(&collation, a.0.as_ref()) != hash_rapid(&collation, b.0.as_ref()))
            {
                return false;
            }
        }
        true
    }

    #[quickcheck_macros::quickcheck]
    fn prop_nocase_hash_matches_case_flips_and_nul_tails(
        prefix_seed: std::vec::Vec<u8>,
        tail_seed: std::vec::Vec<u8>,
        flip_bits: std::vec::Vec<bool>,
    ) -> bool {
        // Given arbitrary mixed-case strings spanning multiple 64-byte chunks and optional embedded NULs
        use rapidhash::fast::RapidHasher;
        let mut s_orig = String::new();
        let mut s_flipped = String::new();
        for (idx, &b) in prefix_seed.iter().take(260).enumerate() {
            let ch = match b % 5 {
                0 => (b'a' + (b % 26)) as char,
                1 => (b'A' + (b % 26)) as char,
                2 => ' ',
                3 => '0',
                _ => 'é',
            };
            s_orig.push(ch);
            let flip = flip_bits.get(idx).copied().unwrap_or(false);
            if flip && ch.is_ascii_alphabetic() {
                s_flipped.push(if ch.is_ascii_lowercase() {
                    ch.to_ascii_uppercase()
                } else {
                    ch.to_ascii_lowercase()
                });
            } else {
                s_flipped.push(ch);
            }
        }
        let tail_len = tail_seed.len().min(80);
        let mut nul_a = s_orig.clone();
        let mut nul_b = s_flipped.clone();
        nul_a.push('\0');
        nul_b.push('\0');
        for &b in &tail_seed[..tail_len] {
            nul_a.push((b'a' + (b % 26)) as char);
            nul_b.push((b'A' + ((b.wrapping_add(7)) % 26)) as char);
        }

        let hash_nocase = |s: &str| {
            let mut h = RapidHasher::new(0);
            let v = ValueRef::Text(crate::types::TextRef::new(
                s,
                crate::types::TextSubtype::Text,
            ));
            CollationSeq::NOCASE.hash_value(v, &mut h);
            h.finish()
        };
        let eq_nocase = |a: &str, b: &str| {
            let va = ValueRef::Text(crate::types::TextRef::new(
                a,
                crate::types::TextSubtype::Text,
            ));
            let vb = ValueRef::Text(crate::types::TextRef::new(
                b,
                crate::types::TextSubtype::Text,
            ));
            CollationSeq::NOCASE.values_equal(va, vb)
        };

        // When comparing and hashing case-flipped pairs and equal-length post-NUL-divergent pairs
        let direct_ok =
            eq_nocase(&s_orig, &s_flipped) && hash_nocase(&s_orig) == hash_nocase(&s_flipped);
        let nul_ok = eq_nocase(&nul_a, &nul_b) && hash_nocase(&nul_a) == hash_nocase(&nul_b);

        // Then NOCASE equality and hashing agree on every pair
        direct_ok && nul_ok
    }
}
