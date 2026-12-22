//! [turso_core::DialectTyper] and [turso_core::StatementTyper] for PostgreSQL.
//!
//! `crate::typing`, the port of PostgreSQL's parse analysis, makes each typing decision from the
//! catalog. This module converts its results and errors for core.

use std::sync::{Arc, LazyLock};

use crate::typing::{Catalog, SearchPath, TyperState};
use turso_core::ast;
use turso_core::dialect::{
    AggregateRequest, AssignTarget, BinaryExprSide, CallResolution, CallTarget, DeclaredType,
    DialectAggFunc, DialectArrayOps, DialectCompareFunc, DialectScalarFunc, DialectTableFunc,
    DialectTyper, DomainConstraints, ExprClauseKind, ForeignKeyComparison, FunctionProperties,
    HashKeys, IoCoercion, KeyOrder, KeyRequirement, KeySearch, OperatorFamily, ResultListUse,
    ScalarRequest, SqlFunctionBody, StatementTyper, UnifyKind,
};
use turso_core::{NamespaceRef, Result};

use crate::namespace::acl::UsageCheck;
use crate::type_catalog::PgCatalog;

#[derive(Clone)]
pub(crate) struct PgTyper {
    typer: TyperState,
    catalog: PgCatalog,
}

impl std::fmt::Debug for PgTyper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgTyper").finish_non_exhaustive()
    }
}

impl PgTyper {
    /// The typer with only the built-in catalog and a new session's settings and search path.
    /// Core uses it before a database's frontend state loads, and tests use it.
    pub(crate) fn of_no_database() -> &'static PgTyper {
        static TYPER: LazyLock<PgTyper> = LazyLock::new(|| PgTyper::new(PgCatalog::default()));
        &TYPER
    }

    /// The typer of `catalog`. Its own search path is only `pg_catalog`. A statement gets its
    /// search path from [DialectTyper::statement_typer].
    // FIXME(pg-typer-hooks): constants are read with a new session's `TimeZone` and
    // `DateStyle`. A `Dialect::typer` that gets the statement's settings replaces this.
    pub(crate) fn new(catalog: PgCatalog) -> PgTyper {
        PgTyper {
            typer: TyperState::for_catalog(&catalog, SearchPath::new(&[]), UsageCheck::Nobody),
            catalog,
        }
    }

    /// The wrapped [TyperState]. Frontend code that is not a core hook calls it directly.
    pub(crate) fn typer(&self) -> &TyperState {
        &self.typer
    }

    pub(crate) fn catalog(&self) -> &PgCatalog {
        &self.catalog
    }

    /// A typer with search path `path` whose schema lookups need `role` to have USAGE.
    /// For statements that the frontend checks without core, such as CREATE FUNCTION.
    pub(crate) fn role_typer(
        &self,
        role: turso_core::security::roles::RoleId,
        path: SearchPath,
    ) -> TyperState {
        TyperState::for_catalog(&self.catalog, path, UsageCheck::Role(role))
    }
}

impl PgTyper {
    /// True when core's comparison of a stored `left` with a stored `right` gives the result of
    /// `family`'s comparison function under `collation`. Then an index on a `left` key can be
    /// searched with a `right` value. Example: an int4 index serves `x < 5::int8`.
    fn engine_order_across(
        &self,
        family: OperatorFamily,
        left: ast::TypeId,
        right: ast::TypeId,
        collation: ast::CollationId,
    ) -> bool {
        self.typer
            .family_compare(family, left, right)
            .is_some_and(|compare| engine_orders_across(compare, collation))
    }

    /// How a search of an index on a `key` column of `family` compares with a value of the type
    /// `value`. None when the family has no comparison function for the two types.
    fn cross_type_order(
        &self,
        family: OperatorFamily,
        key: ast::TypeId,
        value: ast::TypeId,
        collation: ast::CollationId,
    ) -> Option<ast::CrossTypeOrder> {
        let function = self
            .typer
            .family_compare(family, key, value)
            .filter(|function| cross_type_comparison_cannot_fail(*function))?;
        let typed = |ty| ast::ValueType {
            ty: ast::DialectType::plain(ty),
            collation,
        };
        Some(ast::CrossTypeOrder {
            function,
            key: typed(key),
            value: typed(value),
            collation,
        })
    }
}

impl DialectTyper for PgTyper {
    fn statement_typer(
        &self,
        search_order: &[NamespaceRef],
        usage_role: &turso_core::UsageRole,
    ) -> Box<dyn StatementTyper> {
        // A constant such as `'t'::regclass` looks up its name with the statement's search path.
        let typer = TyperState::for_catalog(
            &self.catalog,
            search_path(search_order),
            UsageCheck::Statement(usage_role.clone()),
        );
        Box::new(PgStatementTyper(typer.statement()))
    }

    fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
        search_order: &[NamespaceRef],
        usage_role: &turso_core::UsageRole,
    ) -> Result<ast::ValueType> {
        TyperState::for_catalog(
            &self.catalog,
            search_path(search_order),
            UsageCheck::Statement(usage_role.clone()),
        )
        .type_of_declaration(ty, collation)
    }

    fn declaration_of_type(&self, column: &str, ty: ast::ValueType) -> Result<DeclaredType> {
        let (ty, collation) = self.typer.declaration_of_type(column, ty)?;
        Ok(DeclaredType { ty, collation })
    }

    fn boolean_type(&self) -> ast::TypeId {
        self.typer.boolean_type()
    }

    fn function_info(&self, function: ast::FunctionId) -> FunctionProperties {
        // Fails only for an id with no pg_proc row. Typed nodes name only pg_proc rows.
        let row = self
            .typer
            .function_info(function)
            .unwrap_or_else(|error| panic!("a typed node names function {}: {error}", function.0));
        FunctionProperties {
            sequence: match crate::functions::port(function.0) {
                Some(crate::functions::PortFn::Sequence(sequence)) => Some(sequence),
                _ => None,
            },
            ..row
        }
    }

    fn call_schema_qualifier(&self, target: CallTarget) -> Option<String> {
        let namespace = match target {
            CallTarget::Function(function) => {
                self.catalog
                    .proc_by_oid(function.0)
                    .unwrap_or_else(|| {
                        panic!("pg_proc has no row for the chosen function {}", function.0)
                    })
                    .pronamespace
            }
            // The call form of a cast, such as `int4(x)`: the typer found the type by name.
            CallTarget::Cast(ty) => {
                self.catalog
                    .type_by_oid(ty.0)
                    .unwrap_or_else(|| panic!("pg_type has no row for the cast type {}", ty.0))
                    .typnamespace
            }
        };
        // PostgreSQL always searches pg_catalog.
        (namespace != turso_pg_catalog::PG_CATALOG_NAMESPACE).then(|| {
            self.catalog
                .namespace_name(namespace)
                .unwrap_or_else(|| panic!("pg_namespace has no row {namespace}"))
                .into_owned()
        })
    }

    fn key_order(&self, ty: ast::ValueType, need: KeyRequirement) -> Result<KeyOrder> {
        let mut order = self.typer.key_order(ty, need)?;
        order.native_order = match order.compare {
            Some(compare) => engine_orders_as(compare, order.collation)?,
            None => false,
        };
        Ok(order)
    }

    fn primary_key_is_row_id(&self, ty: ast::ValueType) -> Result<bool> {
        // A row id is stored as an int8, so a key can be the row id only when core orders it
        // as its family does, also against int8. Only integer_ops (int2, int4, int8) has that.
        // FIXME(pg-user-types): a domain over int2, int4 or int8 is not the row id, because
        // pg_amproc names only the base types. Look up the base type when a test needs it.
        let int8 = ast::TypeId(crate::functions::lsyscache::INT8OID);
        let order = self.key_order(ty, KeyRequirement::Order)?;
        Ok(order.native_order
            && order.family.is_some_and(|family| {
                ty.ty.id == int8
                    || self.engine_order_across(family, ty.ty.id, int8, order.collation)
            }))
    }

    fn key_search(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        key: ast::ValueType,
        key_side: BinaryExprSide,
    ) -> Result<Option<KeySearch>> {
        let key_is_right = key_side == BinaryExprSide::Rhs;
        let Some(member) = self.typer.key_search(operator, key.ty.id, key_is_right)? else {
            return Ok(None);
        };
        let order = self.key_order(key, KeyRequirement::Order)?;
        // An index is ordered by its key's collation. An operator with another collation is not.
        if order.collation != ast::CollationId::NONE && order.collation != input_collation {
            return Ok(None);
        }
        let engine_compares = member.key == member.probe
            || (order.native_order
                && self.engine_order_across(
                    member.family,
                    member.key,
                    member.probe,
                    order.collation,
                ));
        let cross_type = if engine_compares {
            None
        } else {
            let Some(order) =
                self.cross_type_order(member.family, member.key, member.probe, input_collation)
            else {
                return Ok(None);
            };
            Some(order)
        };
        Ok(Some(KeySearch {
            strategy: member.strategy,
            order,
            cross_type,
        }))
    }

    fn hash_keys(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        (lhs, lhs_type): (&ast::Expr, ast::ValueType),
        // PostgreSQL decides from the left operand's type alone.
        (rhs, _rhs_type): (&ast::Expr, ast::ValueType),
    ) -> Result<Option<HashKeys>> {
        let Some(hash) = self.typer.hash_keys(operator, lhs_type.ty.id)? else {
            return Ok(None);
        };
        // Workaround: core's hash table matches no NULL key, which is right only for a
        // strict operator. All built-in hash operators are strict.
        // FIXME(pg-hash-join): a hash table that can keep a NULL key replaces this test.
        let operator_function = self
            .catalog
            .operator_by_oid(operator.0)
            .unwrap_or_else(|| panic!("a typed node names operator {}", operator.0))
            .oprcode;
        if !self
            .function_info(ast::FunctionId(operator_function))
            .strict
        {
            return Ok(None);
        }
        // Workaround: a hash support function with no port. The join then tests each pair of rows,
        // which is correct but quadratic.
        // FIXME(pg-hash-join): ports of the missing hash support functions replace this test.
        for function in [hash.left, hash.right] {
            if !crate::environment::has_implementation(&self.catalog, function.0) {
                return Ok(None);
            }
        }
        let key = |function: ast::FunctionId, operand: &ast::Expr| {
            ast::Expr::Typed(Box::new(ast::Typed::Func {
                function,
                args: vec![operand.clone()],
                result: self.function_info(function).result,
                collation: ast::CollationId::NONE,
                // The hash function gets the operator's collation, as in PostgreSQL.
                input_collation,
                format: ast::CoercionForm::ExplicitCall,
            }))
        };
        Ok(Some(HashKeys {
            lhs: key(hash.left, lhs),
            rhs: key(hash.right, rhs),
        }))
    }

    fn foreign_key_comparison(
        &self,
        fk: &turso_core::schema::ForeignKey,
        _child_table: &str,
        child_column: &str,
        child: ast::ValueType,
        parent_column: &str,
        parent: ast::ValueType,
    ) -> Result<ForeignKeyComparison> {
        let constraint = fk
            .constraint_name
            .clone()
            .expect("the translator names each foreign key");
        let operators = self.typer.foreign_key_comparison(
            &constraint,
            child_column,
            parent_column,
            parent.ty.id.0,
            child.ty.id.0,
        )?;
        let comparison = foreign_key_comparison(self, &operators, parent)?;
        let has_action = |action: ast::RefAct| {
            matches!(
                action,
                ast::RefAct::Cascade | ast::RefAct::SetNull | ast::RefAct::SetDefault
            )
        };
        if !(has_action(fk.on_delete) || has_action(fk.on_update)) {
            return Ok(comparison);
        }
        // FIXME(pg-catalog): the action's WHERE uses the `=` that the typer resolves. PostgreSQL
        // uses pfeqop, which can differ (char key, text column). An operator node of pfeqop
        // replaces this.
        let resolves_to_pfeqop = |right: u32| -> Result<bool> {
            let equality = self.typer.equality_operator(parent.ty.id.0, right)?;
            Ok(equality == Some(operators.pfeqop))
        };
        match (&comparison, operators.child_cast) {
            (ForeignKeyComparison::CastChildToType { .. }, Some(cast)) if resolves_to_pfeqop(cast)? => {
                Ok(comparison)
            }
            (ForeignKeyComparison::StoredValues | ForeignKeyComparison::CrossType { .. }, _)
                if resolves_to_pfeqop(child.ty.id.0)? =>
            {
                Ok(comparison)
            }
            // PostgreSQL casts the child column to the opclass input type. The stored values
            // compare as the cast values do, so the checks can cast too.
            (ForeignKeyComparison::StoredValues, Some(cast)) if resolves_to_pfeqop(cast)? => {
                let to = self
                    .typer
                    .foreign_key_cast_type(cast)?;
                Ok(ForeignKeyComparison::CastChildToType { to })
            }
            _ => Err(turso_core::LimboError::NotSupported(
                "an action of a foreign key whose types compare with another operator than = is not supported".to_string(),
            )),
        }
    }

    fn sql_function_body(&self, function: ast::FunctionId) -> Result<Option<SqlFunctionBody>> {
        crate::function_body::sql_body(&self.catalog, function)
    }

    fn scalar_func(&self, request: ScalarRequest) -> Result<Arc<dyn DialectScalarFunc>> {
        match request {
            ScalarRequest::Function(function) => crate::runtime::scalar_code(self, function),
            ScalarRequest::Node(node) => crate::runtime::node_code(self, node),
        }
    }

    fn sequence_of(&self, value: &ast::Datum) -> Result<(NamespaceRef, String)> {
        crate::backend_functions::sequence_of(self.catalog.classes(), value)
    }

    fn compare_func(&self, function: ast::FunctionId) -> Result<Arc<dyn DialectCompareFunc>> {
        crate::runtime::comparison_code(self, function)
    }

    fn search_func(
        &self,
        function: ast::FunctionId,
        connection: &Arc<turso_core::Connection>,
    ) -> Result<Arc<dyn DialectCompareFunc>> {
        crate::runtime::search_code(self, function, connection)
    }

    fn agg_func(&self, request: AggregateRequest) -> Result<Arc<dyn DialectAggFunc>> {
        match request {
            AggregateRequest::Function(function) => crate::runtime::aggregate_code(self, function),
            AggregateRequest::ArraySubLink { column } => crate::runtime::array_sublink_code(column),
        }
    }

    fn table_func(&self, function: ast::FunctionId) -> Result<Arc<dyn DialectTableFunc>> {
        crate::runtime::set_code(self, function)
    }

    fn array_ops(&self, array: ast::ValueType) -> Result<Arc<dyn DialectArrayOps>> {
        crate::runtime::array_code(self, array)
    }

    fn io_coercion(&self, source: ast::TypeId, target: ast::TypeId) -> IoCoercion {
        crate::runtime::io_coercion(self, source, target)
    }

    fn output_function(&self, ty: ast::TypeId) -> (ast::FunctionId, ast::ValueType) {
        crate::runtime::output_function(self, ty)
    }

    fn relabel_changes_stored_form(&self, ty: ast::TypeId) -> bool {
        crate::functions::datum::relabel_converts(ty.0)
    }

    fn domain_constraints(&self, domain: ast::TypeId) -> Result<DomainConstraints> {
        crate::user_types::domain_constraints(self.catalog.user_types(), domain.0)
    }
}

/// How core compares a child value with a parent key value of a foreign key.
/// The checks seek the parent key's index, so the index order must give pfeqop's result.
fn foreign_key_comparison(
    typer: &PgTyper,
    operators: &crate::typing::ForeignKeyOperators,
    parent: ast::ValueType,
) -> Result<ForeignKeyComparison> {
    let opcintype = operators.opcintype;
    // The class's comparison takes its input type, and a binary-coercible type that is stored
    // the same way.
    let stored_as_class_input = |base_type: u32| -> Result<bool> {
        Ok(base_type == opcintype
            || (crate::functions::lsyscache::is_binary_coercible(
                &typer.typer,
                base_type,
                opcintype,
            )? && !crate::functions::datum::relabel_converts(opcintype)))
    };
    if operators.pk_base_type == operators.fk_base_type
        || (stored_as_class_input(operators.pk_base_type)?
            && stored_as_class_input(operators.fk_base_type)?)
    {
        return Ok(ForeignKeyComparison::StoredValues);
    }
    match operators.child_cast {
        // pfeqop is cross-type. The stored values compare correctly when core orders the
        // parent type as the class does, and the two types against each other as the family does.
        // Else the checks call the family's comparison function of the two types.
        None => {
            let family = OperatorFamily(operators.opfamily);
            let parent_order = (operators.pk_base_type == opcintype)
                .then(|| typer.key_order(parent, KeyRequirement::Order))
                .transpose()?
                .filter(|order| order.native_order);
            if parent_order.is_some_and(|order| {
                typer.engine_order_across(
                    family,
                    ast::TypeId(opcintype),
                    ast::TypeId(operators.fk_base_type),
                    order.collation,
                )
            }) {
                return Ok(ForeignKeyComparison::StoredValues);
            }
            let (key, value) = (ast::TypeId(opcintype), ast::TypeId(operators.fk_base_type));
            let searches = (operators.pk_base_type == opcintype)
                .then(|| {
                    typer
                        .cross_type_order(family, key, value, parent.collation)
                        .zip(typer.cross_type_order(family, value, key, parent.collation))
                })
                .flatten();
            if let Some((parent_search, child_search)) = searches {
                return Ok(ForeignKeyComparison::CrossType {
                    parent_search,
                    child_search,
                });
            }
            // FIXME(pg-opfamily): a name column cannot reference a varchar key. PostgreSQL compares
            // the varchar as text. A comparison that converts the parent value replaces this
            // refusal.
            Err(turso_core::LimboError::NotSupported(
                "a foreign key whose columns have types that compare with a cross-type operator is not supported".to_string(),
            ))
        }
        // PostgreSQL casts the child value to the class's input type. Comparing the cast value in
        // the parent key's order is correct when the parent type is stored as that input type.
        Some(cast_type) => {
            if !stored_as_class_input(operators.pk_base_type)? {
                // FIXME(pg-opfamily): the parent type is stored differently from the class's input
                // type. A comparison that converts the parent value too replaces this refusal.
                return Err(turso_core::LimboError::NotSupported(
                    "a foreign key whose parent key type is not stored as the input type of its operator class is not supported".to_string(),
                ));
            }
            let to = typer.typer.foreign_key_cast_type(cast_type)?;
            Ok(ForeignKeyComparison::CastChildToType { to })
        }
    }
}

/// The session's search path: the `search_path` schemas that exist and that the role has
/// USAGE on. Statements get the same schemas, so a run-time lookup finds what they found.
pub(crate) fn session_search_path(conn: &turso_core::Connection) -> SearchPath {
    let search_order: Vec<NamespaceRef> = conn
        .search_order()
        .into_iter()
        .map(|qualifier| qualifier.target)
        .collect();
    search_path(&search_order)
}

/// The search path of `search_order`. Each namespace is a schema of the main database.
fn search_path(search_order: &[NamespaceRef]) -> SearchPath {
    let schemas: Vec<crate::typing::Oid> = search_order
        .iter()
        .map(|namespace| {
            assert_eq!(
                namespace.database_id,
                turso_core::MAIN_DB_ID,
                "the search path of PostgreSQL names schemas of the main database"
            );
            crate::type_catalog::pg_namespace_oid(namespace.id)
        })
        .collect();
    SearchPath::new(&schemas)
}

/// True when core's order of stored keys (integers or bytes) is `compare`'s order under
/// `collation`. Example: true for btint4cmp, false for numeric_cmp, whose stored form is a blob.
/// Each function listed here has a test in [tests].
// FIXME(pg-catalog): hand-codes "the stored form orders as the operator class does".
// PostgreSQL has no catalog column for it.
fn engine_orders_as(compare: ast::FunctionId, collation: ast::CollationId) -> Result<bool> {
    use comparison_functions::*;
    Ok(match compare.0 {
        BTINT2CMP | BTINT4CMP | BTINT8CMP | BTOIDCMP | BTBOOLCMP | BTCHARCMP | DATE_CMP
        | TIME_CMP | TIMESTAMP_CMP | TIMESTAMPTZ_CMP | BYTEACMP | UUID_CMP => true,
        // Under C these compare bytes. With no collation, the comparison function fails, as in
        // PostgreSQL.
        BTTEXTCMP | BTNAMECMP => {
            collation != ast::CollationId::NONE
                && crate::functions::pg_locale::pg_newlocale_from_collation(collation.0)?
                    .collate_is_c
        }
        _ => false,
    })
}

/// As [engine_orders_as], for a cross-type `compare`: integers against integers, and name
/// against text under C. Each function listed here has a test in [tests].
// FIXME(pg-catalog): hand-codes the same fact as [engine_orders_as], for a pair of types.
// A search calls the function of a pair that is not in this list.
fn engine_orders_across(compare: ast::FunctionId, collation: ast::CollationId) -> bool {
    use comparison_functions::*;
    match compare.0 {
        BTINT24CMP | BTINT42CMP | BTINT28CMP | BTINT82CMP | BTINT48CMP | BTINT84CMP => true,
        BTNAMETEXTCMP | BTTEXTNAMECMP => {
            collation != ast::CollationId::NONE
                && matches!(
                    crate::functions::pg_locale::pg_newlocale_from_collation(collation.0),
                    Ok(locale) if locale.collate_is_c
                )
        }
        _ => false,
    }
}

/// Whether the port of `compare` under `collation` never fails for two keys of
/// the type `key_type` ([turso_core::dialect::DialectCompareFunc::infallible]). Tested in
/// `index-key-order.sqltest`. False when a catalog lookup fails, which is always safe.
// FIXME(pg-catalog): hand-codes "the comparison cannot fail". PostgreSQL has no catalog column
// for it. A list of MVCC index keys whose comparison can fail replaces this.
pub(crate) fn comparison_cannot_fail(
    lookups: &dyn crate::functions::lsyscache::TypeLookup,
    compare: ast::FunctionId,
    key_type: crate::typing::Oid,
    collation: ast::CollationId,
) -> bool {
    use comparison_functions::*;
    match compare.0 {
        // These compute a number from the two values and raise no error.
        NUMERIC_CMP | BTFLOAT4CMP | BTFLOAT8CMP | INTERVAL_CMP | NETWORK_CMP => true,
        BTINT2CMP | BTINT4CMP | BTINT8CMP | BTOIDCMP | BTCHARCMP => true,
        // Odd-oid labels read the catalog and can fail, but ADD VALUE refuses an odd oid while an
        // index has the type (check_no_index_key_of_enum), so an index key never hits that path.
        ENUM_CMP => true,
        MACADDR_CMP => true,
        // With no collation the comparison fails. The port has only the C order, and fails for
        // any other collation.
        BPCHARCMP => {
            collation != ast::CollationId::NONE
                && matches!(
                    crate::functions::pg_locale::pg_newlocale_from_collation(collation.0),
                    Ok(locale) if locale.collate_is_c
                )
        }
        // `compareJsonbContainers` compares strings in the database's default collation, and
        // numbers and booleans without an error. The port of a string comparison has only the C
        // order.
        JSONB_CMP => matches!(
            crate::functions::pg_locale::pg_newlocale_from_collation(
                crate::functions::pg_locale::DEFAULT_COLLATION_OID
            ),
            Ok(locale) if locale.collate_is_c
        ),
        // `array_cmp` fails for two arrays of different element types, which one key type cannot
        // hold, and when the comparison of the elements fails.
        BTARRAYCMP => (|| {
            use crate::functions::lsyscache::{get_base_type, get_element_type, lookup_type_cache};
            let element = get_element_type(lookups, get_base_type(lookups, key_type).ok()?).ok()?;
            let element_compare = lookup_type_cache(lookups, element).ok()?.cmp_proc;
            Some(
                element != 0
                    && element_compare != 0
                    && comparison_cannot_fail(
                        lookups,
                        ast::FunctionId(element_compare),
                        element,
                        collation,
                    ),
            )
        })()
        .unwrap_or(false),
        _ => cross_type_comparison_cannot_fail(compare),
    }
}

/// Whether the port of the cross-type `compare` never fails. They compare a value outside the
/// range of the other type as a value above or below all others.
// FIXME(pg-catalog): hand-codes the same fact as [comparison_cannot_fail].
pub(crate) fn cross_type_comparison_cannot_fail(compare: ast::FunctionId) -> bool {
    use comparison_functions::*;
    matches!(
        compare.0,
        BTFLOAT48CMP
            | BTFLOAT84CMP
            | DATE_CMP_TIMESTAMP
            | DATE_CMP_TIMESTAMPTZ
            | TIMESTAMP_CMP_DATE
            | TIMESTAMP_CMP_TIMESTAMPTZ
            | TIMESTAMPTZ_CMP_DATE
            | TIMESTAMPTZ_CMP_TIMESTAMP
    )
}

/// The pg_proc oids of the btree comparison functions that the functions above know.
mod comparison_functions {
    use crate::typing::Oid;

    pub(super) const BTNAMETEXTCMP: Oid = 246;
    pub(super) const BTTEXTNAMECMP: Oid = 253;
    pub(super) const BTINT2CMP: Oid = 350;
    pub(super) const BTINT4CMP: Oid = 351;
    pub(super) const BTFLOAT4CMP: Oid = 354;
    pub(super) const BTFLOAT8CMP: Oid = 355;
    pub(super) const BTOIDCMP: Oid = 356;
    pub(super) const BTCHARCMP: Oid = 358;
    pub(super) const BTNAMECMP: Oid = 359;
    pub(super) const BTTEXTCMP: Oid = 360;
    pub(super) const BTINT8CMP: Oid = 842;
    pub(super) const MACADDR_CMP: Oid = 836;
    pub(super) const NETWORK_CMP: Oid = 926;
    pub(super) const BPCHARCMP: Oid = 1078;
    pub(super) const DATE_CMP: Oid = 1092;
    pub(super) const TIME_CMP: Oid = 1107;
    pub(super) const TIMESTAMPTZ_CMP: Oid = 1314;
    pub(super) const INTERVAL_CMP: Oid = 1315;
    pub(super) const BTBOOLCMP: Oid = 1693;
    pub(super) const NUMERIC_CMP: Oid = 1769;
    pub(super) const BYTEACMP: Oid = 1954;
    pub(super) const TIMESTAMP_CMP: Oid = 2045;
    pub(super) const UUID_CMP: Oid = 2960;
    pub(super) const ENUM_CMP: Oid = 3514;
    pub(super) const BTINT48CMP: Oid = 2188;
    pub(super) const BTINT84CMP: Oid = 2189;
    pub(super) const BTINT24CMP: Oid = 2190;
    pub(super) const BTINT42CMP: Oid = 2191;
    pub(super) const BTINT28CMP: Oid = 2192;
    pub(super) const BTINT82CMP: Oid = 2193;
    pub(super) const BTFLOAT48CMP: Oid = 2194;
    pub(super) const BTFLOAT84CMP: Oid = 2195;
    pub(super) const DATE_CMP_TIMESTAMP: Oid = 2344;
    pub(super) const DATE_CMP_TIMESTAMPTZ: Oid = 2357;
    pub(super) const TIMESTAMP_CMP_DATE: Oid = 2370;
    pub(super) const TIMESTAMPTZ_CMP_DATE: Oid = 2383;
    pub(super) const TIMESTAMP_CMP_TIMESTAMPTZ: Oid = 2526;
    pub(super) const TIMESTAMPTZ_CMP_TIMESTAMP: Oid = 2533;
    pub(super) const BTARRAYCMP: Oid = 382;
    pub(super) const JSONB_CMP: Oid = 4044;
}

struct PgStatementTyper(crate::typing::StatementTyperState);

impl StatementTyper for PgStatementTyper {
    fn type_node(&mut self, node: &mut ast::Expr, context: &dyn ast::ColumnTypes) -> Result<()> {
        self.0.type_node(node, context)
    }

    fn resolve_call(
        &mut self,
        call: &mut ast::Expr,
        context: &dyn ast::ColumnTypes,
    ) -> Result<CallResolution> {
        self.0.resolve_call(call, context)
    }

    fn finish_expr(
        &mut self,
        expr: &mut ast::Expr,
        place: ExprClauseKind,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()> {
        self.0.finish_expr(expr, place, context)
    }

    fn coerce_to_column(
        &mut self,
        expr: &mut ast::Expr,
        target: &AssignTarget<'_>,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()> {
        // FIXME(pg-default-cooking): CREATE TABLE binds defaults before the table is in the
        // catalog, so `c regclass DEFAULT 'r'` in `CREATE TABLE r` fails with 42P01. PostgreSQL
        // cooks defaults after the table exists. Typing defaults after that replaces this.
        self.0.coerce_to_column(expr, target, context)
    }

    fn coerce_sql_body_to_result(
        &mut self,
        body: &mut ast::Expr,
        result: ast::ValueType,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()> {
        self.0.coerce_sql_body_to_result(body, result, context)
    }

    fn make_sql_body_strict(
        &mut self,
        body: &mut ast::Expr,
        parameters: &[ast::DialectType],
        context: &dyn ast::ColumnTypes,
    ) -> Result<()> {
        self.0.make_sql_body_strict(body, parameters, context)
    }

    fn unify(
        &mut self,
        inputs: &mut [&mut ast::Expr],
        contexts: &[&dyn ast::ColumnTypes],
        place: UnifyKind,
    ) -> Result<ast::ValueType> {
        self.0.unify(inputs, contexts, place)
    }

    fn finish_result_list(
        &mut self,
        columns: &mut [&mut ast::Expr],
        usage: ResultListUse,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()> {
        self.0.finish_result_list(columns, usage, context)
    }

    fn function_columns(
        &self,
        call: &ast::Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        context: &dyn ast::ColumnTypes,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)> {
        self.0.function_columns(call, name, alias, columns, context)
    }

    fn value_type(&self, expr: &ast::Expr, context: &dyn ast::ColumnTypes) -> ast::ValueType {
        // FIXME(pg-typer-hooks): the typer fails for a node with no type (a window or
        // set-returning call). Core rejects both before it calls this. A hook that returns a
        // Result replaces this.
        self.0.value_type(expr, context).unwrap_or_else(|error| {
            panic!("the engine asked for the type of a node that has none: {error}")
        })
    }

    fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType {
        self.0.recursive_column_type(non_recursive)
    }

    fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ast::ValueType,
        overall: ast::ValueType,
    ) -> Result<()> {
        self.0
            .check_recursive_column(name, index, declared, overall)
    }

    fn finish_statement(&mut self) -> Result<Vec<ast::DialectType>> {
        self.0.finish_statement()
    }
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::typing::Oid;
    use turso_core::types::AsValueRef;
    use turso_core::{CollationSeq, Value};

    use super::comparison_functions::*;
    use super::*;

    /// A deterministic generator (xorshift64*).
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn values(&mut self, count: usize, make: impl Fn(u64) -> Value) -> Vec<Value> {
            (0..count).map(|_| make(self.next())).collect()
        }
    }

    const GENERATED: usize = 300;

    /// Asserts that [engine_orders_as] says yes for `compare` under `collation`, and that the
    /// engine orders each pair of `values` as the port does.
    fn assert_engine_orders_as(compare: Oid, ty: Oid, collation: u32, values: &[Value]) {
        let compare = ast::FunctionId(compare);
        let collation = ast::CollationId(collation);
        assert!(engine_orders_as(compare, collation).unwrap());
        let code = crate::runtime::comparison_code(PgTyper::of_no_database(), compare).unwrap();
        let key_type = ast::ValueType {
            ty: ast::DialectType::plain(ast::TypeId(ty)),
            collation,
        };
        let site = turso_core::dialect::CallSite {
            function: Some(compare),
            arguments: vec![key_type, key_type],
            result: ast::ValueType {
                ty: ast::DialectType::plain(ast::TypeId(23)),
                collation: ast::CollationId::NONE,
            },
            input_collation: collation,
        };
        for lhs in values {
            for rhs in values {
                let (lhs, rhs) = (lhs.as_value_ref(), rhs.as_value_ref());
                let engine = CollationSeq::BINARY.compare(lhs, rhs);
                let function = code.compare(&site, lhs, rhs).unwrap();
                assert_eq!(engine, function, "{lhs:?} and {rhs:?}");
            }
        }
    }

    fn integer_edges(min: i64, max: i64) -> Vec<i64> {
        vec![min, min + 1, -2, -1, 0, 1, 2, max - 1, max]
    }

    #[test]
    fn engine_orders_int2_as_btint2cmp() {
        let mut values: Vec<Value> = integer_edges(i16::MIN.into(), i16::MAX.into())
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(1).values(GENERATED, |n| datum::int16(n as i16)));
        assert_engine_orders_as(BTINT2CMP, 21, 0, &values);
    }

    #[test]
    fn engine_orders_int4_as_btint4cmp() {
        let mut values: Vec<Value> = integer_edges(i32::MIN.into(), i32::MAX.into())
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(2).values(GENERATED, |n| datum::int32(n as i32)));
        assert_engine_orders_as(BTINT4CMP, 23, 0, &values);
    }

    #[test]
    fn engine_orders_int8_as_btint8cmp() {
        let mut values: Vec<Value> = integer_edges(i64::MIN, i64::MAX)
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(3).values(GENERATED, |n| datum::int64(n as i64)));
        assert_engine_orders_as(BTINT8CMP, 20, 0, &values);
    }

    /// btoidcmp compares unsigned. The stored oid is never negative, so the orders match.
    #[test]
    fn engine_orders_oid_as_btoidcmp() {
        let edges = [
            0,
            1,
            0x7fff_fffe,
            0x7fff_ffff,
            0x8000_0000,
            0x8000_0001,
            u32::MAX - 1,
            u32::MAX,
        ];
        let mut values: Vec<Value> = edges.into_iter().map(datum::oid).collect();
        values.extend(Random(4).values(GENERATED, |n| datum::oid(n as u32)));
        assert_engine_orders_as(BTOIDCMP, 26, 0, &values);
    }

    #[test]
    fn engine_orders_bool_as_btboolcmp() {
        assert_engine_orders_as(BTBOOLCMP, 16, 0, &[datum::bool(false), datum::bool(true)]);
    }

    /// btcharcmp compares unsigned bytes, and the stored form is 0 to 255.
    #[test]
    fn engine_orders_char_as_btcharcmp() {
        let values: Vec<Value> = (0..=u8::MAX).map(datum::char).collect();
        assert_engine_orders_as(BTCHARCMP, 18, 0, &values);
    }

    /// The edges include the two infinite dates.
    #[test]
    fn engine_orders_date_as_date_cmp() {
        let mut values: Vec<Value> = integer_edges(i32::MIN.into(), i32::MAX.into())
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(5).values(GENERATED, |n| datum::int32(n as i32)));
        assert_engine_orders_as(DATE_CMP, 1082, 0, &values);
    }

    #[test]
    fn engine_orders_time_as_time_cmp() {
        /// 24:00:00 is a valid time.
        const USECS_PER_DAY: u64 = 86_400_000_000;
        let mut values: Vec<Value> = [0, 1, USECS_PER_DAY - 1, USECS_PER_DAY]
            .into_iter()
            .map(|time| datum::int64(time as i64))
            .collect();
        values.extend(Random(6).values(GENERATED, |n| {
            datum::int64((n % (USECS_PER_DAY + 1)) as i64)
        }));
        assert_engine_orders_as(TIME_CMP, 1083, 0, &values);
    }

    /// The edges include the two infinite timestamps.
    #[test]
    fn engine_orders_timestamp_as_timestamp_cmp() {
        let mut values: Vec<Value> = integer_edges(i64::MIN, i64::MAX)
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(7).values(GENERATED, |n| datum::int64(n as i64)));
        assert_engine_orders_as(TIMESTAMP_CMP, 1114, 0, &values);
    }

    /// The edges include the two infinite timestamps.
    #[test]
    fn engine_orders_timestamptz_as_timestamptz_cmp() {
        let mut values: Vec<Value> = integer_edges(i64::MIN, i64::MAX)
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(8).values(GENERATED, |n| datum::int64(n as i64)));
        assert_engine_orders_as(TIMESTAMPTZ_CMP, 1184, 0, &values);
    }

    /// Random bytes of length 0 to 7 from a few byte values, so that many share a prefix.
    fn random_bytes(n: u64) -> Vec<u8> {
        const BYTES: [u8; 6] = [0x00, 0x01, 0x61, 0x7f, 0x80, 0xff];
        let length = (n % 8) as usize;
        (0..length)
            .map(|i| BYTES[((n >> (3 + 3 * i)) % BYTES.len() as u64) as usize])
            .collect()
    }

    #[test]
    fn engine_orders_bytea_as_byteacmp() {
        let mut values: Vec<Value> = [&[][..], &[0], &[0, 0], &[0xff], &[0xff, 0], &[1, 0xff]]
            .into_iter()
            .map(|bytes| datum::bytea(bytes.to_vec()))
            .collect();
        values.extend(Random(9).values(GENERATED, |n| datum::bytea(random_bytes(n))));
        assert_engine_orders_as(BYTEACMP, 17, 0, &values);
    }

    #[test]
    fn engine_orders_uuid_as_uuid_cmp() {
        let mut values: Vec<Value> = [[0; 16], [0xff; 16]]
            .into_iter()
            .map(crate::functions::uuid::uuid)
            .collect();
        let mut random = Random(10);
        for _ in 0..GENERATED {
            let mut data = [0u8; 16];
            data[..8].copy_from_slice(&random.next().to_be_bytes());
            // Few values for the first bytes, so that many values share them.
            data[0] %= 3;
            data[8..].copy_from_slice(&random.next().to_be_bytes());
            values.push(crate::functions::uuid::uuid(data));
        }
        assert_engine_orders_as(UUID_CMP, 2950, 0, &values);
    }

    /// Random text of 0 to 5 characters of 1 to 4 UTF-8 bytes, so that many share a prefix.
    fn random_text(n: u64) -> Value {
        const CHARACTERS: [char; 16] = [
            ' ',
            '0',
            'A',
            'Z',
            'a',
            'z',
            '~',
            '\u{7f}',
            '\u{80}',
            'é',
            'ß',
            '\u{800}',
            '中',
            '\u{ffff}',
            '\u{10000}',
            '\u{10ffff}',
        ];
        let length = (n % 6) as usize;
        let text: String = (0..length)
            .map(|i| CHARACTERS[((n >> (3 + 4 * i)) % 16) as usize])
            .collect();
        datum::text(text)
    }

    fn texts(seed: u64) -> Vec<Value> {
        let mut values: Vec<Value> = ["", "a", "a ", "aa", "ab", "b", "A", "é", "e\u{301}"]
            .into_iter()
            .map(datum::text)
            .collect();
        values.extend(Random(seed).values(GENERATED, random_text));
        values
    }

    /// Collations that order by bytes: the database default (builtin C.UTF-8), libc C and POSIX,
    /// and the builtin ones.
    const BYTE_ORDER_COLLATIONS: [u32; 6] = [100, 950, 951, 962, 811, 6411];

    #[test]
    fn engine_orders_text_as_bttextcmp_under_a_c_collation() {
        let values = texts(11);
        for collation in BYTE_ORDER_COLLATIONS {
            assert_engine_orders_as(BTTEXTCMP, 25, collation, &values);
        }
    }

    #[test]
    fn engine_orders_varchar_as_bttextcmp_under_a_c_collation() {
        let values = texts(12);
        for collation in BYTE_ORDER_COLLATIONS {
            assert_engine_orders_as(BTTEXTCMP, 1043, collation, &values);
        }
    }

    #[test]
    fn engine_orders_name_as_btnamecmp_under_a_c_collation() {
        let values = texts(13);
        for collation in BYTE_ORDER_COLLATIONS {
            assert_engine_orders_as(BTNAMECMP, 19, collation, &values);
        }
    }

    fn integers(ty: Oid, seed: u64) -> Vec<Value> {
        let (min, max, make): (i64, i64, fn(u64) -> Value) = match ty {
            21 => (i16::MIN.into(), i16::MAX.into(), |n| datum::int16(n as i16)),
            23 => (i32::MIN.into(), i32::MAX.into(), |n| datum::int32(n as i32)),
            20 => (i64::MIN, i64::MAX, |n| datum::int64(n as i64)),
            other => unreachable!("type {other} is no integer type"),
        };
        let mut values: Vec<Value> = integer_edges(min, max)
            .into_iter()
            .map(datum::int64)
            .collect();
        values.extend(Random(seed).values(GENERATED, make));
        values
    }

    /// As [assert_engine_orders_family_across], in the integer family.
    fn assert_engine_orders_across(compare: Oid, left: Oid, right: Oid) {
        /// integer_ops.
        const INTEGER_BTREE_FAMILY: Oid = 1976;
        assert_engine_orders_family_across(
            INTEGER_BTREE_FAMILY,
            compare,
            (left, &integers(left, u64::from(left))),
            (right, &integers(right, u64::from(right) + 100)),
            0,
        );
    }

    /// Asserts that `family` has `compare` for `left` and `right`, that [engine_orders_across]
    /// says yes under `collation`, and that core compares each pair as the port does.
    fn assert_engine_orders_family_across(
        family: Oid,
        compare: Oid,
        (left, lefts): (Oid, &[Value]),
        (right, rights): (Oid, &[Value]),
        collation: u32,
    ) {
        let typer = PgTyper::of_no_database();
        let family = OperatorFamily(family);
        let collation = ast::CollationId(collation);
        let (left, right) = (ast::TypeId(left), ast::TypeId(right));
        assert!(typer.engine_order_across(family, left, right, collation));
        assert_eq!(
            typer.typer.family_compare(family, left, right),
            Some(ast::FunctionId(compare))
        );
        let compare = ast::FunctionId(compare);
        let code = crate::runtime::comparison_code(typer, compare).unwrap();
        let value_type = |ty, collation| ast::ValueType {
            ty: ast::DialectType::plain(ty),
            collation,
        };
        let site = turso_core::dialect::CallSite {
            function: Some(compare),
            arguments: vec![value_type(left, collation), value_type(right, collation)],
            result: value_type(ast::TypeId(23), ast::CollationId::NONE),
            input_collation: collation,
        };
        for lhs in lefts {
            for rhs in rights {
                let (lhs, rhs) = (lhs.as_value_ref(), rhs.as_value_ref());
                let engine = CollationSeq::BINARY.compare(lhs, rhs);
                let function = code.compare(&site, lhs, rhs).unwrap();
                assert_eq!(engine, function, "{lhs:?} and {rhs:?}");
            }
        }
    }

    /// text_ops.
    const TEXT_BTREE_FAMILY: Oid = 1994;

    #[test]
    fn engine_orders_text_and_name_as_bttextnamecmp_and_btnametextcmp_under_a_c_collation() {
        let (texts, names) = (texts(14), texts(15));
        for collation in BYTE_ORDER_COLLATIONS {
            assert_engine_orders_family_across(
                TEXT_BTREE_FAMILY,
                BTTEXTNAMECMP,
                (25, &texts),
                (19, &names),
                collation,
            );
            assert_engine_orders_family_across(
                TEXT_BTREE_FAMILY,
                BTNAMETEXTCMP,
                (19, &names),
                (25, &texts),
                collation,
            );
        }
    }

    #[test]
    fn engine_orders_int2_and_int4_as_btint24cmp_and_btint42cmp() {
        assert_engine_orders_across(BTINT24CMP, 21, 23);
        assert_engine_orders_across(BTINT42CMP, 23, 21);
    }

    #[test]
    fn engine_orders_int2_and_int8_as_btint28cmp_and_btint82cmp() {
        assert_engine_orders_across(BTINT28CMP, 21, 20);
        assert_engine_orders_across(BTINT82CMP, 20, 21);
    }

    #[test]
    fn engine_orders_int4_and_int8_as_btint48cmp_and_btint84cmp() {
        assert_engine_orders_across(BTINT48CMP, 23, 20);
        assert_engine_orders_across(BTINT84CMP, 20, 23);
    }

    /// float4 and float8 put NaN last, integer and float8 share no family, and text and name
    /// are in byte order only under C.
    #[test]
    fn engine_does_not_order_other_pairs() {
        /// float_ops.
        const FLOAT_BTREE_FAMILY: Oid = 1970;
        const INTEGER_BTREE_FAMILY: Oid = 1976;
        let typer = PgTyper::of_no_database();
        // The last three: text and name under a non-byte libc collation, an ICU one, and none.
        for (family, left, right, collation) in [
            (FLOAT_BTREE_FAMILY, 700, 701, 0),
            (FLOAT_BTREE_FAMILY, 701, 700, 0),
            (INTEGER_BTREE_FAMILY, 23, 701, 0),
            (TEXT_BTREE_FAMILY, 25, 19, 12360),
            (TEXT_BTREE_FAMILY, 19, 25, 12362),
            (TEXT_BTREE_FAMILY, 25, 19, 0),
        ] {
            assert!(!typer.engine_order_across(
                OperatorFamily(family),
                ast::TypeId(left),
                ast::TypeId(right),
                ast::CollationId(collation)
            ));
        }
    }

    /// bpchar ignores trailing spaces, float8 puts NaN last and -0 equal to 0, numeric is a blob
    /// of digits.
    #[test]
    fn engine_does_not_order_other_types() {
        const BPCHARCMP: Oid = 1078;
        const BTFLOAT8CMP: Oid = 355;
        const NUMERIC_CMP: Oid = 1769;
        for compare in [BPCHARCMP, BTFLOAT8CMP, NUMERIC_CMP] {
            let compare = ast::FunctionId(compare);
            assert!(!engine_orders_as(compare, ast::CollationId(100)).unwrap());
        }
        // A non-byte libc collation, an ICU one, and none.
        for collation in [12360, 12362, 0] {
            let collation = ast::CollationId(collation);
            assert!(!engine_orders_as(ast::FunctionId(BTTEXTCMP), collation).unwrap());
        }
    }

    /// An index search with a value of another type runs the function of the pair, or core compares
    /// the stored values. A btree pair for which neither is possible reads the whole index.
    #[test]
    fn each_btree_comparison_of_two_types_serves_an_index_search() {
        /// The btree access method.
        const BTREE: Oid = 403;
        let c_collation = ast::CollationId(950);
        let mut pairs = 0;
        for row in &turso_pg_catalog::PG_AMPROC {
            let is_btree = turso_pg_catalog::PG_OPFAMILY
                .iter()
                .any(|family| family.oid == row.amprocfamily && family.opfmethod == BTREE);
            if !is_btree || row.amprocnum != 1 || row.amproclefttype == row.amprocrighttype {
                continue;
            }
            let compare = ast::FunctionId(row.amproc);
            assert!(
                engine_orders_across(compare, c_collation)
                    || cross_type_comparison_cannot_fail(compare),
                "function {}",
                row.amproc
            );
            pairs += 1;
        }
        assert_eq!(pairs, 16);
    }

    /// int2, int4 and int8 compare with int8 in integer_ops. oid, date, time, timestamp and bool
    /// are stored as integers too, but have no comparison with int8.
    #[test]
    fn the_integer_types_are_the_row_id() {
        let typer = PgTyper::of_no_database();
        let is_row_id = |ty: Oid, collation: u32| {
            typer
                .primary_key_is_row_id(ast::ValueType {
                    ty: ast::DialectType::plain(ast::TypeId(ty)),
                    collation: ast::CollationId(collation),
                })
                .unwrap()
        };
        // int2, int4, int8.
        for ty in [21, 23, 20] {
            assert!(is_row_id(ty, 0), "type {ty}");
        }
        // bool, "char", oid, date, time, timestamp, timestamptz, bytea,
        // uuid, numeric, float4, float8, money, interval, bpchar.
        for ty in [
            16, 18, 26, 1082, 1083, 1114, 1184, 17, 2950, 1700, 700, 701, 790, 1186, 1042,
        ] {
            assert!(
                !is_row_id(ty, if ty == 1042 { 950 } else { 0 }),
                "type {ty}"
            );
        }
        // text, varchar and name, with the collations "default" and "C".
        for ty in [25, 1043, 19] {
            for collation in [100, 950] {
                assert!(!is_row_id(ty, collation), "type {ty}");
            }
        }
    }
}
