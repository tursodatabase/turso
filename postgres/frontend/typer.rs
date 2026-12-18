//! The type system of the PostgreSQL dialect, as the engine sees it: the
//! hooks of [turso_core::DialectTyper] and [turso_core::StatementTyper]
//! over the typer of `crate::typing`.
//!
//! The typer decides every type, operator, function and cast from the
//! catalog ([crate::type_catalog::PgCatalog]). This module only carries its
//! answers and its errors to the engine.

use std::sync::{Arc, LazyLock};

use crate::typing::{Catalog, SearchPath, Typer};
use turso_core::ast;
use turso_core::dialect::{
    AggregateCode, AggregateRequest, ArrayCode, AssignTarget, BinaryExprSide, CallShape,
    CallTarget, ChosenCall, ComparisonCode, DeclaredType, DialectTyper, DomainConstraints,
    ExprPlace, ForeignKeyComparison, FunctionProperties, HashKeys, IoCoercion, KeyNeed, KeyOrder,
    KeySearch, OperatorFamily, ResultListUse, ScalarCode, ScalarRequest, SqlBody, StatementTyper,
    Strategy, TableFunctionCode, UnifyPlace,
};
use turso_core::{NamespaceRef, Result};

use crate::environment::{engine_error, PgEnvironment};
use crate::namespace::acl::UsageCheck;
use crate::type_catalog::PgCatalog;

/// The typer of the PostgreSQL dialect.
#[derive(Clone)]
pub(crate) struct PgTyper {
    typer: Typer,
    catalog: PgCatalog,
}

impl std::fmt::Debug for PgTyper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgTyper").finish_non_exhaustive()
    }
}

impl PgTyper {
    /// The typer of no database: the built-in catalog rows, the settings of
    /// a new session and the search path of a new session. It types what is
    /// read without a schema (see [turso_core::Dialect::typer]) and the
    /// columns of the catalogs, which have built-in types only.
    pub(crate) fn of_no_database() -> &'static PgTyper {
        static TYPER: LazyLock<PgTyper> = LazyLock::new(|| PgTyper::new(PgCatalog::default()));
        &TYPER
    }

    /// The typer of the catalog rows `catalog`. A statement gives it the
    /// search path of the statement ([DialectTyper::statement_typer]). Its own
    /// search path has only `pg_catalog`, for the questions that are not
    /// about a statement: those find a name of another schema only when the
    /// name has its schema.
    // FIXME(pg-typer-contract): the typer reads a constant with the settings
    // of a new session (`TimeZone`, `DateStyle`). A `Dialect::typer` that
    // also gets the settings of the statement replaces it.
    pub(crate) fn new(catalog: PgCatalog) -> PgTyper {
        let environment = PgEnvironment::of_new_session(catalog.clone());
        PgTyper {
            typer: Typer::new(
                Arc::new(catalog.clone()),
                Arc::new(environment),
                SearchPath::new(&[]),
            ),
            catalog,
        }
    }

    /// The typer of `crate::typing`, for the questions of the frontend
    /// that are not hooks of the engine.
    pub(crate) fn typer(&self) -> &Typer {
        &self.typer
    }

    pub(crate) fn catalog(&self) -> &PgCatalog {
        &self.catalog
    }

    /// A typer with the search path `path` whose lookups of a schema by
    /// name need the USAGE of `role` (LookupExplicitNamespace), for a
    /// statement that the frontend checks without the engine.
    pub(crate) fn role_typer(
        &self,
        role: turso_core::security::roles::RoleId,
        path: SearchPath,
    ) -> Typer {
        let environment = PgEnvironment::of_new_session_checking(
            self.catalog.clone(),
            crate::namespace::acl::UsageCheck::Role(role),
        );
        Typer::new(Arc::new(self.catalog.clone()), Arc::new(environment), path)
    }
}

impl PgTyper {
    /// Whether the engine's own comparison of a stored value of type `left`
    /// with a stored value of type `right` gives the result of the
    /// comparison function of `family` for the two types (pg_amproc with
    /// amproclefttype `left` and amprocrighttype `right`, such as btint84cmp).
    /// `collation` is the collation that the function gets, which is the
    /// collation of the key: a function that compares texts orders them
    /// with it. With true, a search in an index on a `left` key, whose keys
    /// are in the engine's order, takes a `right` value as its key. False is
    /// always safe: the statement then reads each row.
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
}

impl DialectTyper for PgTyper {
    fn statement_typer(
        &self,
        search_order: &[NamespaceRef],
        usage_role: &turso_core::UsageRole,
    ) -> Box<dyn StatementTyper> {
        // A constant such as `'t'::regclass` looks up its name while the
        // statement is typed, through the search path of the statement.
        let typer = crate::catalog_session::CatalogSession::statement_typer(
            &self.catalog,
            search_path(search_order),
            usage_role,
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
        let usage = UsageCheck::Statement(usage_role.clone());
        let environment = PgEnvironment::of_new_session_checking(self.catalog.clone(), usage);
        Typer::new(
            Arc::new(self.catalog.clone()),
            Arc::new(environment),
            search_path(search_order),
        )
        .column_type(ty, collation)
        .map_err(engine_error)
    }

    fn declaration_of_type(&self, column: &str, ty: ast::ValueType) -> Result<DeclaredType> {
        let (ty, collation) = self.typer.declared_type(column, ty).map_err(engine_error)?;
        Ok(DeclaredType { ty, collation })
    }

    fn boolean_type(&self) -> ast::TypeId {
        self.typer.boolean()
    }

    fn function_info(&self, function: ast::FunctionId) -> FunctionProperties {
        // The typer fails only for an id that pg_proc has no row for. The
        // engine asks about the functions of typed nodes, which the typer
        // wrote from pg_proc rows.
        let row = self
            .typer
            .function(function)
            .unwrap_or_else(|error| panic!("a typed node names function {}: {error}", function.0));
        FunctionProperties {
            sequence: crate::backend_functions::sequence_code(function.0),
            ..row
        }
    }

    fn call_schema_qualifier(&self, target: CallTarget) -> Option<String> {
        let namespace = match target {
            // The typer chose the function from its pg_proc row.
            CallTarget::Function(function) => {
                self.catalog
                    .proc_by_oid(function.0)
                    .unwrap_or_else(|| {
                        panic!("pg_proc has no row for the chosen function {}", function.0)
                    })
                    .pronamespace
            }
            // The typer found the type of the call form of a cast by the
            // written name, from its pg_type row (FuncNameAsType).
            CallTarget::Cast(ty) => {
                self.catalog
                    .type_by_oid(ty.0)
                    .unwrap_or_else(|| panic!("pg_type has no row for the cast type {}", ty.0))
                    .typnamespace
            }
        };
        // PostgreSQL searches pg_catalog with every search path
        // (recomputeNamespacePath in namespace.c).
        (namespace != turso_pg_catalog::PG_CATALOG_NAMESPACE).then(|| {
            self.catalog
                .namespace_name(namespace)
                .unwrap_or_else(|| panic!("pg_namespace has no row {namespace}"))
                .into_owned()
        })
    }

    fn key_order(&self, ty: ast::ValueType, need: KeyNeed) -> Result<KeyOrder> {
        let mut order = self.typer.key_order(ty, need).map_err(engine_error)?;
        order.engine_order = match order.compare {
            Some(compare) => engine_orders_as(compare, order.collation)?,
            None => false,
        };
        Ok(order)
    }

    fn primary_key_is_row_id(&self, ty: ast::ValueType) -> Result<bool> {
        // A row id has the stored form of an int8. So a key can be the row
        // id when the engine orders its values as the operator family of the
        // type does, and also orders them against an int8 as the family
        // does. pg_amproc has a comparison function with int8 only in the
        // btree family integer_ops: for int2, int4 and int8.
        // FIXME(pg-user-types): a domain over int2, int4 or int8 is not the
        // row id here. key_order finds the family of the base type
        // (get_default_opclass reads the base type), but the comparison
        // below asks pg_amproc with the type of the column, the domain, and
        // pg_amproc names only the base types; a domain over int8 also
        // fails the test against int8. PostgreSQL uses the operator class of
        // the base type for a domain (getBaseType in GetDefaultOpClass).
        // Look up the base type here when a test shows that a key that is
        // the row id still runs the CHECK constraints of its domain.
        let int8 = ast::TypeId(crate::functions::lsyscache::INT8OID);
        let order = self.key_order(ty, KeyNeed::Order)?;
        Ok(order.engine_order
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
        let Some(member) = self
            .typer
            .key_member(operator, key.ty.id, key_is_right)
            .map_err(engine_error)?
        else {
            return Ok(None);
        };
        let order = self.key_order(key, KeyNeed::Order)?;
        // An index is in the order of the collation of its key. An operator
        // that compares with another collation has another order
        // (IndexCollMatchesExprColl in PostgreSQL).
        if order.collation != ast::CollationId::NONE && order.collation != input_collation {
            return Ok(None);
        }
        // FIXME(pg-opfamily): a member between two types, such as int8 = int4,
        // gets a search only when the engine's comparison of the stored
        // values is the order of the family for the two types. For each other
        // pair PostgreSQL compares the key of the search with the comparison
        // function of the two types (pg_amproc), which an index of the engine
        // does not keep: the engine has one comparison for each index key.
        if member.key != member.probe
            && !(order.engine_order
                && self.engine_order_across(
                    member.family,
                    member.key,
                    member.probe,
                    order.collation,
                ))
        {
            return Ok(None);
        }
        Ok(Some(KeySearch {
            strategy: member.strategy,
            order,
        }))
    }

    fn hash_keys(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        (lhs, lhs_type): (&ast::Expr, ast::ValueType),
        // PostgreSQL decides from the type of the left operand alone
        // (check_hashjoinable).
        (rhs, _rhs_type): (&ast::Expr, ast::ValueType),
    ) -> Result<Option<HashKeys>> {
        let Some(hash) = self
            .typer
            .hash_functions(operator, lhs_type.ty.id)
            .map_err(engine_error)?
        else {
            return Ok(None);
        };
        // Workaround for the hash table of the engine, in which a NULL key
        // is equal to no key. That is right only for an operator that is
        // NULL for a NULL operand. PostgreSQL also hashes the keys of an
        // operator that is not strict, and a NULL key then has the hash 0
        // (ExecHashJoin). Each operator of a built-in hash operator family
        // is strict.
        // FIXME(pg-hash-join): a hash table that can keep a NULL key
        // replaces this test.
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
        // Workaround for a hash support function with no port. The join
        // then tests each pair of rows with the operator, which gives the
        // rows that PostgreSQL gives, in a time that grows with the product
        // of the two row counts.
        // FIXME(pg-hash-join): the ports of the hash support functions of
        // pg_amproc that have none replace this test.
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
                // The hash function gets the collation of the operator
                // (ExecHashTableCreate reads it from the hash clause).
                input_collation,
                format: ast::CoercionForm::ExplicitCall,
            }))
        };
        Ok(Some(HashKeys {
            lhs: key(hash.left, lhs),
            rhs: key(hash.right, rhs),
        }))
    }

    fn family_operator(
        &self,
        family: OperatorFamily,
        left: ast::TypeId,
        right: ast::TypeId,
        strategy: Strategy,
    ) -> Option<ast::OperatorId> {
        self.typer.family_operator(family, left, right, strategy)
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
        let operators = self
            .typer
            .foreign_key_operators(
                &constraint,
                child_column,
                parent_column,
                parent.ty.id.0,
                child.ty.id.0,
            )
            .map_err(engine_error)?;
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
        // FIXME(pg-catalog): the WHERE of an action compares the parent key
        // value with the child column, or with its cast value, with the `=`
        // that the typer resolves for their types. PostgreSQL compares with
        // pfeqop (conpfeqop of pg_constraint), which can be another
        // operator: for a char parent key and a text child column, `=`
        // resolves to =(text,text) and pfeqop is =(character,character).
        // An action that compares with an operator node of pfeqop replaces
        // this check and its refusal.
        let resolves_to_pfeqop = |right: u32| -> Result<bool> {
            let equality = self
                .typer
                .equality_operator(parent.ty.id.0, right)
                .map_err(engine_error)?;
            Ok(equality == Some(operators.pfeqop))
        };
        match (&comparison, operators.child_cast) {
            (ForeignKeyComparison::CastChildToType { .. }, Some(cast)) if resolves_to_pfeqop(cast)? => {
                Ok(comparison)
            }
            (ForeignKeyComparison::StoredValues, _) if resolves_to_pfeqop(child.ty.id.0)? => {
                Ok(comparison)
            }
            // PostgreSQL casts the child column of the WHERE to the input
            // type of the operator class (ri_GenerateQual). The stored
            // values compare as the cast values do, so the checks can cast
            // too.
            (ForeignKeyComparison::StoredValues, Some(cast)) if resolves_to_pfeqop(cast)? => {
                let to = self
                    .typer
                    .foreign_key_cast_type(cast)
                    .map_err(engine_error)?;
                Ok(ForeignKeyComparison::CastChildToType { to })
            }
            _ => Err(turso_core::LimboError::NotSupported(
                "an action of a foreign key whose types compare with another operator than = is not supported".to_string(),
            )),
        }
    }

    fn sql_function_body(&self, function: ast::FunctionId) -> Result<Option<SqlBody>> {
        crate::function_body::sql_body(&self.catalog, function)
    }

    fn scalar_code(&self, request: ScalarRequest) -> Result<Arc<dyn ScalarCode>> {
        match request {
            ScalarRequest::Function(function) => crate::runtime::scalar_code(self, function),
            ScalarRequest::Node(node) => crate::runtime::node_code(self, node),
        }
    }

    fn sequence_of(&self, value: &ast::Datum) -> Result<(NamespaceRef, String)> {
        crate::backend_functions::sequence_of(self.catalog.classes(), value)
    }

    fn comparison_code(&self, function: ast::FunctionId) -> Result<Arc<dyn ComparisonCode>> {
        crate::runtime::comparison_code(self, function)
    }

    fn aggregate_code(&self, request: AggregateRequest) -> Result<Arc<dyn AggregateCode>> {
        match request {
            AggregateRequest::Function(function) => crate::runtime::aggregate_code(self, function),
            AggregateRequest::ArraySubLink { column } => crate::runtime::array_sublink_code(column),
        }
    }

    fn table_function_code(&self, function: ast::FunctionId) -> Result<Arc<dyn TableFunctionCode>> {
        crate::runtime::set_code(self, function)
    }

    fn array_code(&self, array: ast::ValueType) -> Result<Arc<dyn ArrayCode>> {
        crate::runtime::array_code(self, array)
    }

    fn io_coercion(&self, source: ast::TypeId, target: ast::TypeId) -> IoCoercion {
        crate::runtime::io_coercion(self, source, target)
    }

    fn output_function(&self, ty: ast::TypeId) -> (ast::FunctionId, ast::ValueType) {
        crate::runtime::output_function(self, ty)
    }

    fn relabel_changes_stored_form(&self, ty: ast::TypeId) -> bool {
        crate::runtime::relabel_converts(ty)
    }

    fn domain_constraints(&self, domain: ast::TypeId) -> Result<DomainConstraints> {
        crate::user_types::domain_constraints(self.catalog.user_types(), domain.0)
    }
}

/// How the engine compares a child value with a parent value of a foreign
/// key whose equality operators PostgreSQL chose as `operators`, when the
/// parent key column has the type `parent`. The checks seek the index of the
/// parent key with the child value, and the index compares in the order of
/// the operator class of the parent key. So the engine compares the stored
/// values when the order of that class gives pfeqop's result for them.
fn foreign_key_comparison(
    typer: &PgTyper,
    operators: &crate::typing::ForeignKeyOperators,
    parent: ast::ValueType,
) -> Result<ForeignKeyComparison> {
    let opcintype = operators.opcintype;
    // The comparison function of the class takes values of its input type,
    // and values of a type that is binary-coercible to it when the engine
    // stores both types in one form.
    let stored_as_class_input = |base_type: u32| -> Result<bool> {
        Ok(base_type == opcintype
            || (typer
                .typer
                .is_binary_coercible(base_type, opcintype)
                .map_err(engine_error)?
                && !crate::runtime::relabel_converts(ast::TypeId(opcintype))))
    };
    if operators.pk_base_type == operators.fk_base_type
        || (stored_as_class_input(operators.pk_base_type)?
            && stored_as_class_input(operators.fk_base_type)?)
    {
        return Ok(ForeignKeyComparison::StoredValues);
    }
    match operators.child_cast {
        // pfeqop compares the parent key type with another type. The engine
        // compares the stored values as pfeqop does when it orders values of
        // the parent key type as the class does, and orders values of the two
        // types against each other as the comparison function of the family
        // for the two types does.
        None => {
            let family = OperatorFamily(operators.opfamily);
            // The comparison function gets the collation of the parent key.
            let parent_order = (operators.pk_base_type == opcintype)
                .then(|| typer.key_order(parent, KeyNeed::Order))
                .transpose()?
                .filter(|order| order.engine_order);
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
            // FIXME(pg-catalog): PostgreSQL compares the key values with
            // the cross-type btree operator that it stores in
            // pg_constraint.conpfeqop, such as =(timestamp,date) of the
            // family datetime_ops. The engine seeks an index of the parent
            // key only in the order of the parent key type, with keys of
            // that type. A search that calls the comparison function of the
            // family for the two types replaces this refusal.
            Err(turso_core::LimboError::NotSupported(
                "a foreign key whose columns have types that compare with a cross-type operator is not supported".to_string(),
            ))
        }
        // PostgreSQL casts the child value to the input type of the
        // operator class, and compares it with ppeqop. The engine compares
        // the cast value with a parent value in the order of the parent key,
        // which is ppeqop's order when the parent type is stored as a value
        // of the input type of the class.
        Some(cast_type) => {
            if !stored_as_class_input(operators.pk_base_type)? {
                // FIXME(pg-opfamily): the parent key type is stored in
                // another form than the input type of its operator class.
                // A comparison that converts the parent value too replaces
                // this refusal.
                return Err(turso_core::LimboError::NotSupported(
                    "a foreign key whose parent key type is not stored as the input type of its operator class is not supported".to_string(),
                ));
            }
            let to = typer
                .typer
                .foreign_key_cast_type(cast_type)
                .map_err(engine_error)?;
            Ok(ForeignKeyComparison::CastChildToType { to })
        }
    }
}

/// The search path of the session of `conn` (`activeSearchPath`): the
/// schemas of the `search_path` setting that exist and whose USAGE the role
/// of the session has. The engine gives a statement the same schemas
/// ([DialectTyper::statement_typer]), so a lookup at run time finds what the
/// statement finds.
pub(crate) fn session_search_path(conn: &turso_core::Connection) -> SearchPath {
    let search_order: Vec<NamespaceRef> = conn
        .search_order()
        .into_iter()
        .map(|qualifier| qualifier.target)
        .collect();
    search_path(&search_order)
}

/// The search path of the namespaces `search_order` of the engine
/// (`activeSearchPath`). PostgreSQL has one database, so each namespace is a
/// schema of the main database.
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

/// Whether the engine's order of the stored values of keys is the order of
/// the btree comparison function `compare` under the collation `collation`:
/// the order of integers for an integer form, and the order of the bytes
/// for a text form or a blob form. Each function here has a test in
/// [tests] that compares both orders over edge values and generated values.
/// A function without such a test is not here.
// FIXME(pg-catalog): this hand-codes the fact "the stored form orders as the
// operator class does", for which PostgreSQL has no catalog column. Each
// other comparison is a call of the comparison function.
fn engine_orders_as(compare: ast::FunctionId, collation: ast::CollationId) -> Result<bool> {
    use comparison_functions::*;
    Ok(match compare.0 {
        BTINT2CMP | BTINT4CMP | BTINT8CMP | BTOIDCMP | BTBOOLCMP | BTCHARCMP | DATE_CMP
        | TIME_CMP | TIMESTAMP_CMP | TIMESTAMPTZ_CMP | BYTEACMP | UUID_CMP => true,
        // varstr_cmp compares the bytes when the collation is C. A key with
        // no collation fails in the comparison function, as PostgreSQL
        // fails at the first comparison.
        BTTEXTCMP | BTNAMECMP => {
            collation != ast::CollationId::NONE
                && crate::functions::pg_locale::pg_newlocale_from_collation(collation.0)?
                    .collate_is_c
        }
        _ => false,
    })
}

/// Whether the engine's comparison of a stored value of one type with a
/// stored value of another type gives the result of the cross-type btree
/// comparison function `compare` under the collation `collation`. The
/// integer types all store an integer, so the engine compares the numbers,
/// as the functions do. A name and a text both store a text, and
/// btnametextcmp and bttextnamecmp call varstr_cmp, which compares the
/// bytes when the collation is C. Each function here has a test in [tests]
/// over the edge values of both types.
// FIXME(pg-catalog): this hand-codes the same fact as [engine_orders_as], for
// a pair of types.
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

/// Whether the port of the btree comparison function `compare` under the
/// collation `collation` orders every two stored values of its type and
/// returns no error ([turso_core::dialect::ComparisonCode::total]). Each
/// function here has a port with no error path, or a port whose error
/// paths no key of an index reaches (enum_cmp), and a test of its order
/// over edge values in `index-key-order.sqltest`. A function without both
/// is not here.
// FIXME(pg-catalog): this hand-codes the fact "the comparison function
// cannot fail", for which PostgreSQL has no catalog column: its btree gives
// the error of a comparison function to the statement. A list of index keys
// of the MVCC journal mode whose comparison can fail replaces it.
pub(crate) fn comparison_cannot_fail(
    compare: ast::FunctionId,
    collation: ast::CollationId,
) -> bool {
    use comparison_functions::*;
    match compare.0 {
        // cmp_numerics, float4_cmp_internal, float8_cmp_internal,
        // interval_cmp_internal and network_cmp_internal compute a number
        // from the two values and raise no error.
        NUMERIC_CMP | BTFLOAT4CMP | BTFLOAT8CMP | INTERVAL_CMP | NETWORK_CMP => true,
        // enum_cmp_internal compares two even oids as numbers and reads no
        // catalog. When one oid is odd, it reads the sort orders of the
        // catalog that the comparison code holds, and fails for a label
        // that this catalog does not have. No comparison of the keys of a
        // stored index gets such a label. While an index has a key of the
        // type, ALTER TYPE ... ADD VALUE fails if the type has a label with
        // an odd oid or the new label gets one
        // (check_no_index_key_of_enum). So a type with an odd label keeps
        // its labels as long as the index is there, and each catalog that
        // built the order of the index has each of them. No statement
        // removes a label.
        ENUM_CMP => true,
        // macaddr_cmp_internal compares the six bytes and raises no error.
        MACADDR_CMP => true,
        // bpcharcmp calls varstr_cmp, which raises an error for a key with
        // no collation. The port has the order of a C collation only, and
        // gives an error for each other collation.
        BPCHARCMP => {
            collation != ast::CollationId::NONE
                && matches!(
                    crate::functions::pg_locale::pg_newlocale_from_collation(collation.0),
                    Ok(locale) if locale.collate_is_c
                )
        }
        _ => false,
    }
}

/// The pg_proc oids of the btree comparison functions whose order
/// [engine_orders_as], [engine_orders_across] and [comparison_cannot_fail]
/// know.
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
}

/// The typing of one statement.
struct PgStatementTyper(crate::typing::StatementTyper);

impl StatementTyper for PgStatementTyper {
    fn type_node(&mut self, node: &mut ast::Expr, context: &dyn ast::BoundTypes) -> Result<()> {
        self.0.type_node(node, context).map_err(engine_error)
    }

    fn resolve_call(
        &mut self,
        call: &mut ast::Expr,
        shape: CallShape,
        context: &dyn ast::BoundTypes,
    ) -> Result<ChosenCall> {
        self.0.call(call, shape, context).map_err(engine_error)
    }

    fn finish_expr(
        &mut self,
        expr: &mut ast::Expr,
        place: ExprPlace,
        context: &dyn ast::BoundTypes,
    ) -> Result<()> {
        self.0.finish(expr, place, context).map_err(engine_error)
    }

    fn coerce_to_column(
        &mut self,
        expr: &mut ast::Expr,
        target: &AssignTarget<'_>,
        context: &dyn ast::BoundTypes,
    ) -> Result<()> {
        // FIXME(pg-default-cooking): for CREATE TABLE, core's
        // `translate_create_table` calls `Column::bind_default`, which calls
        // `bind_column_default` (core/translate/expr/binding.rs) and so this
        // function, before the table is in the catalog. The conversion of a
        // constant to the type of the column runs its input function now, so
        // `c regclass DEFAULT 'r'` in `CREATE TABLE r` fails with 42P01.
        // PostgreSQL cooks the defaults (cookDefault) after heap_create, when
        // the table exists. Typing the defaults after the table is in the
        // catalog replaces this.
        self.0.assign(expr, target, context).map_err(engine_error)
    }

    fn coerce_sql_body_to_result(
        &mut self,
        body: &mut ast::Expr,
        result: ast::ValueType,
        context: &dyn ast::BoundTypes,
    ) -> Result<()> {
        self.0
            .function_result(body, result, context)
            .map_err(engine_error)
    }

    fn make_sql_body_strict(
        &mut self,
        body: &mut ast::Expr,
        parameters: &[ast::DialectType],
        context: &dyn ast::BoundTypes,
    ) -> Result<()> {
        self.0
            .strict_function_body(body, parameters, context)
            .map_err(engine_error)
    }

    fn unify(
        &mut self,
        inputs: &mut [&mut ast::Expr],
        contexts: &[&dyn ast::BoundTypes],
        place: UnifyPlace,
    ) -> Result<ast::ValueType> {
        self.0.unify(inputs, contexts, place).map_err(engine_error)
    }

    fn finish_result_list(
        &mut self,
        columns: &mut [&mut ast::Expr],
        usage: ResultListUse,
        context: &dyn ast::BoundTypes,
    ) -> Result<()> {
        self.0
            .finish_result_list(columns, usage, context)
            .map_err(engine_error)
    }

    fn function_columns(
        &self,
        call: &ast::Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        context: &dyn ast::BoundTypes,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)> {
        self.0
            .function_columns(call, name, alias, columns, context)
            .map_err(engine_error)
    }

    fn value_type(&self, expr: &ast::Expr, context: &dyn ast::BoundTypes) -> ast::ValueType {
        // FIXME(pg-typer-contract): the typer fails for a node that has no
        // type: a window call or a set-returning call that stays a node of
        // the engine. The hook of the engine returns no error, and the
        // engine refuses both calls before it asks for their type. A hook
        // that returns a Result replaces the panic.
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
            .map_err(engine_error)
    }

    fn finish_statement(&mut self) -> Result<Vec<ast::DialectType>> {
        self.0.finish_statement().map_err(engine_error)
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

    /// A generator of the same values in each run (xorshift64*).
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        /// `count` values that `make` builds from random numbers.
        fn values(&mut self, count: usize, make: impl Fn(u64) -> Value) -> Vec<Value> {
            (0..count).map(|_| make(self.next())).collect()
        }
    }

    /// The count of generated values of each test.
    const GENERATED: usize = 300;

    /// Asserts that [engine_orders_as] says yes for `compare` under
    /// `collation`, and that the engine orders each pair of `values` as the
    /// port of `compare` does. `ty` is the type of the keys.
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

    /// The edge values of the integers of a range.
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

    /// btoidcmp compares the oids as unsigned numbers. The stored form is
    /// not negative, so the order of the integers is the same.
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

    /// btcharcmp compares the bytes as unsigned numbers, and the stored
    /// form is the byte from 0 to 255.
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
        /// The microseconds of a day: 24:00:00 is a time.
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

    /// Bytes of a random length from 0 to 7, from a few byte values, so
    /// that many values share a prefix.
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

    /// Texts of a random length from 0 to 5 characters, from characters of
    /// one to four bytes in UTF-8, so that many texts share a prefix.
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

    /// The texts of the tests of the text types.
    fn texts(seed: u64) -> Vec<Value> {
        let mut values: Vec<Value> = ["", "a", "a ", "aa", "ab", "b", "A", "é", "e\u{301}"]
            .into_iter()
            .map(datum::text)
            .collect();
        values.extend(Random(seed).values(GENERATED, random_text));
        values
    }

    /// The collations whose order is the order of the bytes: the default
    /// collation of the database (builtin C.UTF-8), the libc collations C and
    /// POSIX, and the builtin collations.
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

    /// The integers of a type: its edge values and generated values.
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

    /// Asserts that the typer's integer family has the comparison function
    /// `compare` for `left` and `right` values, that [engine_orders_across]
    /// says yes for it, and that the engine compares each `left` value with
    /// each `right` value as the port of `compare` does.
    fn assert_engine_orders_across(compare: Oid, left: Oid, right: Oid) {
        /// The btree family of the integer types (integer_ops).
        const INTEGER_BTREE_FAMILY: Oid = 1976;
        assert_engine_orders_family_across(
            INTEGER_BTREE_FAMILY,
            compare,
            (left, &integers(left, u64::from(left))),
            (right, &integers(right, u64::from(right) + 100)),
            0,
        );
    }

    /// Asserts that the btree family `family` has the comparison function
    /// `compare` for values of the type of `left` and of the type of
    /// `right`, that [engine_orders_across] says yes for it under
    /// `collation`, and that the engine compares each value of `left` with
    /// each value of `right` as the port of `compare` does.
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

    /// The btree family of text and name (text_ops).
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

    /// No other pair of types: float4 and float8 put NaN last, and an
    /// integer and a float8 have no comparison function in one family. A
    /// text and a name are in the order of the bytes only under a C
    /// collation.
    #[test]
    fn engine_does_not_order_other_pairs() {
        /// The btree family of the float types (float_ops).
        const FLOAT_BTREE_FAMILY: Oid = 1970;
        const INTEGER_BTREE_FAMILY: Oid = 1976;
        let typer = PgTyper::of_no_database();
        // The last three: a text and a name under a libc collation and an
        // ICU collation whose order is not the order of the bytes, and
        // under no collation.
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

    /// The comparison of these types is not the order of their stored form,
    /// or no test proves it: bpchar ignores trailing spaces, float8 puts NaN
    /// last and -0 equal to 0, numeric is a blob of digits.
    #[test]
    fn engine_does_not_order_other_types() {
        const BPCHARCMP: Oid = 1078;
        const BTFLOAT8CMP: Oid = 355;
        const NUMERIC_CMP: Oid = 1769;
        for compare in [BPCHARCMP, BTFLOAT8CMP, NUMERIC_CMP] {
            let compare = ast::FunctionId(compare);
            assert!(!engine_orders_as(compare, ast::CollationId(100)).unwrap());
        }
        // A libc collation and an ICU collation whose order is not the
        // order of the bytes, and no collation.
        for collation in [12360, 12362, 0] {
            let collation = ast::CollationId(collation);
            assert!(!engine_orders_as(ast::FunctionId(BTTEXTCMP), collation).unwrap());
        }
    }

    /// The types whose single-column PRIMARY KEY is the row id of its table:
    /// int2, int4 and int8, which pg_amproc compares with int8 in
    /// integer_ops and which the engine orders as integers. An oid, a date,
    /// a time, a timestamp and a boolean have the stored form of an integer
    /// too, but pg_amproc has no comparison of them with int8. The stored
    /// form of the other types is not an integer.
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
