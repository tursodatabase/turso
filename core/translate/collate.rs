use std::{borrow::Borrow, cmp::Ordering, collections::HashMap, hash::Hasher, str::FromStr as _};

use crate::ast::{self, Expr, UnaryOperator};
use crate::dialect::{DialectOrdering, KeyRequirement};
use branches::{likely, unlikely};
use icu_collator::{options::CollatorOptions, Collator, CollatorBorrowed};
use icu_locale::Locale;

use crate::{
    function::ExternalCollation,
    sync::{Arc, LazyLock, RwLock, Weak},
    translate::{
        catalog::CatalogContext,
        emitter::Resolver,
        expr_context::{ExprContext, ExprProperties},
        plan::{Plan, SelectPlan, TableReferences},
    },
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

    /// Orders two values. Values of different kinds order as NULL, numbers,
    /// text, blobs, and two texts compare with the text collation.
    /// Panics for a typed dialect's order. Use [Self::try_compare] for it.
    #[inline(always)]
    pub fn compare(&self, lhs: ValueRef, rhs: ValueRef) -> Ordering {
        match (self, lhs, rhs) {
            (Self::Text(collation), ValueRef::Text(lhs), ValueRef::Text(rhs)) => {
                collation.compare_strings(lhs.as_str(), rhs.as_str())
            }
            // The rowid at the end of an index key is an integer. This arm keeps the compare
            // inline: the general order of values is a function call.
            (
                Self::Text(_),
                ValueRef::Numeric(Numeric::Integer(lhs)),
                ValueRef::Numeric(Numeric::Integer(rhs)),
            ) => lhs.cmp(&rhs),
            (Self::Text(_), _, _) => lhs.cmp(&rhs),
            (Self::Dialect(_), _, _) => {
                unreachable!("a dialect comparison can fail: use CollationSeq::try_compare")
            }
        }
    }

    /// [Self::compare] that returns a dialect comparison function's error.
    #[inline(always)]
    pub(crate) fn try_compare(&self, lhs: ValueRef, rhs: ValueRef) -> Result<Ordering> {
        match self {
            Self::Text(_) => Ok(self.compare(lhs, rhs)),
            Self::Dialect(ordering) => ordering.compare(lhs, rhs),
        }
    }

    /// Feeds `value` to `hasher` so that values that [Self::compare] calls
    /// equal hash the same. Integers hash like the equal REAL, so 10 and 10.0
    /// land in the same bucket.
    #[inline]
    pub(crate) fn hash_value(&self, value: ValueRef, hasher: &mut impl Hasher) {
        let collation = match self {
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
/// right operand is column `column` of `query`. In a compound SELECT, the
/// column of the rightmost SELECT gives the text collation, as in SQLite.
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
    text_comparison_collation(lhs, &lhs_context, rhs, &rhs_context)
}

/// The collation that `x IN (y1, ..., yN)` compares with. When x or any item
/// has a dialect type with an order, every comparison uses that order.
/// Otherwise the text collation is the one of x alone, as in SQLite.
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
    expr_text_collation(lhs, context, context.catalog()).map(CollationSeq::Text)
}

/// The collation of one expression, BINARY when it has none. Sort, grouping,
/// DISTINCT, compound select, window partition and index keys use it. An
/// expression of a dialect type uses the order of that type.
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
    expr_text_collation(expr, context, context.catalog()).map(CollationSeq::Text)
}

/// The text collation of an expression by SQLite's rules alone, BINARY when
/// it has none.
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
/// Each expression comes with the context its columns refer to. An expression
/// of a dialect type with an order decides first.
pub(crate) fn first_collation<'a, 'c, 's: 'c>(
    exprs: impl IntoIterator<Item = (&'a Expr, ExprContext<'c, 's>)> + Clone,
) -> Result<CollationSeq> {
    if let Some(collation) = engine_order_of_typed_keys(exprs.clone(), KeyRequirement::Equality)? {
        return Ok(collation);
    }
    first_text_collation(exprs).map(CollationSeq::Text)
}

/// The collation that column `column` of a compound SELECT compares with,
/// where `arms` are its SELECTs. A SELECT or a row of a VALUES list whose
/// column has a dialect type with an order decides. Otherwise the text
/// collation of the leftmost SELECT whose column has one, as in SQLite's
/// `multiSelectCollSeq`.
pub(super) fn compound_column_collation(
    arms: &[&SelectPlan],
    column: usize,
    resolver: &Resolver,
) -> Result<CollationSeq> {
    let values = compound_column_exprs(arms, column, resolver);
    if let Some(collation) = engine_order_of_typed_keys(values, KeyRequirement::Equality)? {
        return Ok(collation);
    }
    first_text_collation(compound_result_column_exprs(arms, column, resolver))
        .map(CollationSeq::Text)
}

/// Sets the types of a compound query's result columns in a typed dialect: each column is
/// cast to the common type of the SELECTs. Resolves the common type left to right:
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
        let names: Vec<Option<compact_str::CompactString>> = arms
            .iter()
            .map(|arm| {
                arm.result_columns[column]
                    .name(&arm.table_references)
                    .map(Into::into)
            })
            .collect();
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
        for (arm, name) in arms.iter_mut().zip(names) {
            let SelectPlan {
                result_columns,
                table_references,
                ..
            } = &mut **arm;
            let result_column = &mut result_columns[column];
            result_column.value_type = Some(common);
            // A column that is cast to the common type keeps its name.
            // Example: `SELECT a FROM t UNION SELECT 1.5` has a column `a`.
            if result_column.name(table_references) != name.as_deref() {
                result_column.implicit_column_name = name;
                result_column.name_source = crate::translate::plan::NameSource::Text;
            }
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

/// Casts each VALUES column to the common type of its values, with the typer.
/// Example: `VALUES (1), (1.5)` has a numeric column.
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
pub(crate) fn key_order_collation(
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

/// Calls [crate::dialect::DialectChecks::check_schema_expression_is_immutable].
/// Example: PostgreSQL fails `CREATE INDEX ON t ((random()))` with 42P17.
///
/// `expr` is the expression that core runs. CREATE INDEX calls this for its
/// expressions after it binds the names of all of them, because PostgreSQL
/// reports an unknown name in one of them first. The binder of schema
/// expressions makes the check for a generated column itself, on a planned
/// copy of the expression as written, so each statement that binds one does
/// the check.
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
        Expr::Register { register } => Ok(metadata.register_collation(*register)),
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
        Expr::Typed(_) | Expr::Unresolved(_) => {
            crate::translate::expr::panic_sqlite_rule_on_typed_node("collation rules", expr.into())
        }
        Expr::FunctionCall { args, .. } => args.iter().for_each(|arg| f(arg)),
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
        Expr::Parenthesized(exprs) => exprs.iter().for_each(|expr| f(expr)),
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
        // Given an adversarial corpus of SQLite values across all types,
        // float/int edges, NaNs, collations, and NULs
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

                    // Then CollationSeq::values_equal matches compare().is_eq()
                    // and equal values always share a hash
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

            // Then values_equal matches compare().is_eq(), is symmetric, and
            // equal values hash identically on both hashers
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
