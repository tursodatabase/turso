//! Triggers that execute a trigger function: the rows of `pg_trigger`.
//!
//! `pg_trigger` is a catalog of [`crate::catalog_table`]. `CREATE TRIGGER`
//! inserts a row in its stored table with the next oid of the database, and
//! two rows in `pg_depend`: the trigger depends on its function, and goes
//! away with its table. A trigger of `UPDATE OF` also depends on each column
//! of its list, and a trigger with a WHEN condition on what the condition
//! uses ([`crate::trigger_when`]), so `DROP COLUMN` of such a column fails.
//! `DROP TRIGGER` deletes these rows, and so does a statement that drops the
//! table or the function. The load of the schema state reads the rows and
//! gives each table its triggers.
//!
//! The schema state keeps each trigger as one `Arc<Trigger>` of core, with a
//! [`PgTriggerData`]. Core knows a trigger by its `Arc`, so the state gives
//! the same `Arc` at each call of [`turso_core::Dialect::table_triggers`].
//! A core trigger of `UPDATE OF` has the event `UPDATE`, and its
//! [`PgTriggerData`] has the numbers of the columns, which `RENAME COLUMN`
//! does not change. [`fired_triggers`] compares them with the columns that a
//! statement sets.
//!
//! A statement that fires such a trigger runs the body that
//! [`crate::plpgsql`] compiles from the trigger function.

use std::sync::Arc;

use turso_core::ast;
use turso_core::namespace::NamespaceId;
use turso_core::schema::{BTreeTable, Schema, Trigger};
use turso_core::trigger_body::FiringEvent;
use turso_core::{
    CatalogApply, CatalogEffect, CmdContext, Connection, Insn, LimboError, Numeric, ProgramBuilder,
    Result, Value, MAIN_DB_ID, TEMP_DB_ID,
};
use turso_pg_catalog::{
    column_position, CatalogTable, PgClass, PgProc, PgTrigger, PG_CATALOG_NAMESPACE,
};
use turso_pg_parser::errcodes::{
    ERRCODE_DUPLICATE_COLUMN, ERRCODE_DUPLICATE_OBJECT, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::translator::PgFunctionTarget;
use turso_pg_parser::triggers::{
    PgCreateTriggerStmt, PgDropTriggerStmt, WrittenName, TRIGGER_TYPE_BEFORE, TRIGGER_TYPE_DELETE,
    TRIGGER_TYPE_INSERT, TRIGGER_TYPE_ROW, TRIGGER_TYPE_UPDATE,
};

use crate::attributes::AttrNumber;
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::classes::{
    cannot_open_relation, class_catalog, class_kind_of_letter, ClassCatalog, ClassKind,
    RelationClass,
};
use crate::depends::{self, Dependency, DependencyKind, ExpressionUses, ObjectAddress, Oid};
use crate::descriptions::undefined_relation;
use crate::error::{not_supported, sqlstate_error};
use crate::function_catalog::Function;
use crate::functions::encode::{hex_decode, hex_encode};
use crate::functions::lsyscache::TRIGGEROID;
use crate::functions::session::TriggerRow;
use crate::node_tree::NodeTree;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::plpgsql::TriggerValues;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};
use crate::sql_functions::SqlFunction;

const TGRELID_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgrelid");
const TGPARENTID_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgparentid");
const TGNAME_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgname");
const TGFOID_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgfoid");
const TGTYPE_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgtype");
const TGENABLED_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgenabled");
const TGISINTERNAL_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgisinternal");
const TGCONSTRRELID_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgconstrrelid");
const TGCONSTRINDID_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgconstrindid");
const TGCONSTRAINT_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgconstraint");
const TGDEFERRABLE_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgdeferrable");
const TGINITDEFERRED_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tginitdeferred");
const TGNARGS_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgnargs");
const TGATTR_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgattr");
const TGARGS_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgargs");
const TGQUAL_COLUMN: usize = column_position(PgTrigger::COLUMNS, "tgqual");

/// What `pg_trigger` keeps for a trigger, beside what core reads.
#[derive(Debug, Clone)]
pub(crate) struct PgTriggerData {
    pub(crate) oid: i64,
    /// `tgrelid`: the table of the trigger.
    table_oid: i64,
    /// `tgfoid`: the trigger function.
    function_oid: i64,
    /// `tgargs`: the arguments that the trigger gives the function.
    arguments: Vec<String>,
    /// `tgattr`: the numbers of the columns of `UPDATE OF`, in the order of
    /// the statement. Empty for a trigger without `UPDATE OF`.
    pub(crate) columns: Vec<AttrNumber>,
    /// `tgqual`: the WHEN condition as [`crate::trigger_when`] saves it.
    pub(crate) when: Option<NodeTree>,
}

impl PgTriggerData {
    /// The data of `trigger`, None for a trigger of `sqlite_schema`.
    pub(crate) fn of(trigger: &Trigger) -> Option<&Self> {
        trigger.catalog_data().downcast_ref()
    }

    /// The values of the TG_ variables of `trigger`, whose data this is, in
    /// `schema`, the schema whose state has the trigger.
    pub(crate) fn trigger_values<'a>(
        &'a self,
        trigger: &'a Trigger,
        schema: &'a Schema,
    ) -> Result<TriggerValues<'a>> {
        let class = class_catalog(schema)
            .and_then(|classes| classes.get_by_oid(self.table_oid))
            .ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "the trigger {} of {} is on no table",
                    self.oid,
                    PgTrigger::NAME
                ))
            })?;
        Ok(TriggerValues {
            trigger,
            arguments: &self.arguments,
            table_oid: class.oid,
            table_name: &class.relname,
            schema_name: crate::catalog::schema_name_of(schema, class.relnamespace),
        })
    }

    /// The trigger function of the trigger in `schema`, the schema whose
    /// state has the trigger. DROP FUNCTION does not drop a function that a
    /// trigger executes, so only a damaged catalog has a trigger without its
    /// function.
    pub(crate) fn function<'a>(&self, schema: &'a Schema) -> Result<&'a Arc<SqlFunction>> {
        schema_state(schema)
            .zip(u32::try_from(self.function_oid).ok())
            .and_then(|(state, oid)| state.functions.by_oid(oid)?.as_sql())
            .ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "the trigger {} of {} executes the function {}, which does not exist",
                    self.oid,
                    PgTrigger::NAME,
                    self.function_oid
                ))
            })
    }
}

/// The triggers of `pg_trigger` on a table, in the order of their oids.
#[derive(Debug, Clone, Default)]
pub(crate) struct TableTriggers(Vec<Arc<Trigger>>);

/// Two lists are equal when they have the same triggers, as core compares
/// triggers: by their `Arc`.
impl PartialEq for TableTriggers {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len() && self.0.iter().zip(&other.0).all(|(a, b)| Arc::ptr_eq(a, b))
    }
}

impl Eq for TableTriggers {}

impl TableTriggers {
    /// Each trigger with its data.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&Arc<Trigger>, &PgTriggerData)> {
        self.0.iter().map(|trigger| {
            let data = PgTriggerData::of(trigger).expect("a trigger of pg_trigger has its data");
            (trigger, data)
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The trigger named `name`, with its data. A name is unique on a table.
    pub(crate) fn get(&self, name: &str) -> Option<(&Arc<Trigger>, &PgTriggerData)> {
        self.iter().find(|(trigger, _)| trigger.name == name)
    }

    /// Adds the trigger `name` on `event` of the table `table_name`, with
    /// `data`, after the other ones.
    pub(crate) fn push(
        &mut self,
        name: String,
        event: ast::TriggerEvent,
        data: PgTriggerData,
        table_name: &str,
    ) {
        let trigger = Trigger::of_catalog(
            name,
            table_name.to_string(),
            ast::TriggerTime::Before,
            event,
            Arc::new(data),
        );
        self.0.push(Arc::new(trigger));
    }

    fn remove(&mut self, name: &str) {
        self.0.retain(|trigger| trigger.name != name);
    }

    /// The triggers with the new name `table_name` of their table. Each one
    /// is a new `Arc`, because a copy of the schema can share the old ones.
    pub(crate) fn renamed_table(&self, table_name: &str) -> Self {
        let mut renamed = Self::default();
        for (trigger, data) in self.iter() {
            renamed.push(
                trigger.name.clone(),
                trigger.event.clone(),
                data.clone(),
                table_name,
            );
        }
        renamed
    }
}

/// The triggers of `pg_trigger` on table `table` of `namespace` that a
/// statement with the change `event` to the table fires.
pub(crate) fn fired_triggers<'a>(
    schema: &'a Schema,
    namespace: NamespaceId,
    table: &'a str,
    event: &'a FiringEvent<'_>,
) -> impl Iterator<Item = &'a Arc<Trigger>> {
    let class = class_catalog(schema).and_then(|classes| classes.get_by_name(namespace, table));
    class.into_iter().flat_map(move |class| {
        class
            .reltriggers
            .iter()
            .filter(move |(trigger, data)| {
                event.fires(&trigger.event)
                    && (data.columns.is_empty()
                        || updates_a_column(schema, class, &data.columns, event))
            })
            .map(|(trigger, _)| trigger)
    })
}

/// Whether an UPDATE of the table of `class` with the change `event` updates
/// one of `columns`, the `tgattr` of a trigger.
fn updates_a_column(
    schema: &Schema,
    class: &RelationClass,
    columns: &[AttrNumber],
    event: &FiringEvent<'_>,
) -> bool {
    let table = engine_table(schema, class);
    // FIXME(pg-triggers): A generated column in the list makes the trigger fire
    // for each UPDATE. This is correct only when the table has a BEFORE UPDATE
    // trigger FOR EACH ROW, and tursopg stores no other UPDATE triggers. For an
    // AFTER trigger on a table without one, PostgreSQL counts a generated column
    // as updated only when the UPDATE sets a column that it reads (see
    // ExecInitGenerated in nodeModifyTable.c). A list of the columns that
    // PostgreSQL counts as updated (ExecGetAllUpdatedCols) would replace this.
    columns.iter().any(|number| {
        let position = class
            .columns
            .position(*number)
            .expect("DROP COLUMN does not drop a column of UPDATE OF");
        let column = &table.columns()[position];
        column.is_generated() || event.sets_column(&column.name)
    })
}

/// The query that reads the rows of the stored table of `pg_trigger` in the
/// order of their oids, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgTrigger::NAME)
        .then(|| {
            format!(
                "SELECT oid, tgrelid, tgname, tgfoid, tgtype, tgnargs, tgargs, tgattr, tgqual FROM {} ORDER BY oid",
                PgTrigger::NAME
            )
        })
}

/// The oid of the table of `row`, a row that [`schema_state_query`] read,
/// and the name, the event and the data of its trigger. Stored rows are
/// input from disk, so an invalid row is corruption.
pub(crate) fn trigger_from_row(
    row: &[Value],
) -> Result<(i64, String, ast::TriggerEvent, PgTriggerData)> {
    let corrupt =
        || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgTrigger::NAME));
    let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(table_oid)), Value::Text(name), Value::Numeric(Numeric::Integer(function_oid)), Value::Numeric(Numeric::Integer(tgtype)), Value::Numeric(Numeric::Integer(count)), Value::Text(arguments), Value::Text(tgattr), tgqual] =
        row
    else {
        return Err(corrupt());
    };
    if *oid < FIRST_NORMAL_OBJECT_ID || *table_oid <= 0 || *function_oid <= 0 {
        return Err(corrupt());
    }
    let event = [
        ast::TriggerEvent::Insert,
        ast::TriggerEvent::Delete,
        ast::TriggerEvent::Update,
    ]
    .into_iter()
    .find(|event| trigger_type(event) == *tgtype)
    .ok_or_else(corrupt)?;
    let arguments = parse_arguments(arguments.as_str())
        .filter(|arguments| i64::try_from(arguments.len()).ok() == Some(*count))
        .ok_or_else(corrupt)?;
    // Each value of tgattr is the number of a column. Only indkey has 0, for
    // an expression.
    let columns: Vec<AttrNumber> = crate::indexes::column_numbers_of_vector(tgattr.as_str())
        .and_then(|numbers| numbers.into_iter().collect())
        .ok_or_else(corrupt)?;
    // Only an UPDATE trigger has columns, and its list names a column once.
    let repeats = columns
        .iter()
        .enumerate()
        .any(|(i, number)| columns[..i].contains(number));
    if repeats || (!columns.is_empty() && event != ast::TriggerEvent::Update) {
        return Err(corrupt());
    }
    let when = match tgqual {
        Value::Null => None,
        Value::Text(tgqual) => Some(NodeTree::decode(tgqual.as_str()).ok_or_else(corrupt)?),
        _ => return Err(corrupt()),
    };
    let data = PgTriggerData {
        oid: *oid,
        table_oid: *table_oid,
        function_oid: *function_oid,
        arguments,
        columns,
        when,
    };
    Ok((*table_oid, name.as_str().to_string(), event, data))
}

/// Reads back what [`stored_arguments`] wrote. None when it is not valid.
fn parse_arguments(text: &str) -> Option<Vec<String>> {
    let all_bytes = hex_decode(text.strip_prefix("\\x")?).ok()?;
    let mut bytes = all_bytes.as_slice();
    let mut arguments = Vec::new();
    while !bytes.is_empty() {
        let end = bytes.iter().position(|byte| *byte == 0)?;
        arguments.push(String::from_utf8(bytes[..end].to_vec()).ok()?);
        bytes = &bytes[end + 1..];
    }
    Some(arguments)
}

/// What CREATE TRIGGER stores, after the checks of [`check_create`].
struct CheckedCreate<'a> {
    class: &'a RelationClass,
    function: Arc<SqlFunction>,
    /// `tgattr`: the numbers of the columns of `UPDATE OF`.
    columns: Vec<AttrNumber>,
    /// `tgqual`, and what the condition uses.
    when: Option<(NodeTree, ExpressionUses)>,
}

/// Checks a CREATE TRIGGER statement as PostgreSQL does, and returns what
/// the statement stores. As in PostgreSQL, the checks are of the kind of the
/// relation, the privileges, the WHEN condition, the function, the name and
/// then the columns of `UPDATE OF`.
fn check_create<'a>(ctx: &CmdContext<'a>, stmt: &PgCreateTriggerStmt) -> Result<CheckedCreate<'a>> {
    let (conn, schema) = (ctx.connection, ctx.schema);
    let Some(class) = find_table(conn, schema, &stmt.table, false)? else {
        let builtin = builtin_relation(&stmt.table)
            .ok_or_else(|| undefined_relation(stmt.table.0.as_deref(), &stmt.table.1))?;
        let kind = class_kind_of_letter(&builtin.relkind.to_string())
            .expect("pg_catalog and information_schema have only tables, views and indexes");
        check_relation_kind(kind, builtin.relname)?;
        // As in PostgreSQL's IsSystemRelation, a relation with a pinned oid
        // is a system catalog.
        if builtin.oid < turso_pg_catalog::FIRST_UNPINNED_OBJECT_ID {
            return Err(sqlstate_error(
                ERRCODE_INSUFFICIENT_PRIVILEGE,
                format!(
                    "permission denied: \"{}\" is a system catalog",
                    builtin.relname
                ),
                None,
            ));
        }
        // A table of information_schema is not a system catalog, so
        // PostgreSQL creates the trigger. The stored pg_class has no row for
        // the table, so tursopg cannot store a trigger on it.
        return Err(not_supported(format!(
            "a trigger on the built-in table \"{}\"",
            builtin.relname
        )));
    };
    let name = &class.relname;
    check_relation_kind(class.relkind, name)?;
    let engine_name = class.engine_name.as_deref().unwrap_or(name);
    if !conn.current_role_is_superuser()
        && !crate::classes::role_has_relation_privilege(
            schema,
            class.relnamespace,
            engine_name,
            conn.current_role(),
            ast::Privilege::Trigger,
        )
    {
        return Err(sqlstate_error(
            ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for table {name}"),
            None,
        ));
    }
    let when = stmt
        .when
        .as_ref()
        .map(|when| crate::trigger_when::check_when(ctx, class, &stmt.event, when))
        .transpose()?;
    let function = trigger_function(conn, schema, &stmt.function)?;
    if class.reltriggers.get(&stmt.name).is_some() {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!(
                "trigger \"{}\" for relation \"{name}\" already exists",
                stmt.name
            ),
            None,
        ));
    }
    let columns = update_of_columns(schema, class, &stmt.event)?;
    Ok(CheckedCreate {
        class,
        function,
        columns,
        when,
    })
}

/// The numbers of the columns of `UPDATE OF` in `event`, the event of a
/// trigger on the table of `class`. Fails as CreateTriggerFiringOn of
/// PostgreSQL does for a name that no column of the table has, also the name
/// of a system column, and for a column that the list names twice.
fn update_of_columns(
    schema: &Schema,
    class: &RelationClass,
    event: &ast::TriggerEvent,
) -> Result<Vec<AttrNumber>> {
    let ast::TriggerEvent::UpdateOf(names) = event else {
        return Ok(Vec::new());
    };
    let table = engine_table(schema, class);
    let mut numbers = Vec::new();
    for name in names.iter().map(ast::Name::as_str) {
        let Some((position, _)) = table.get_column(name) else {
            return Err(sqlstate_error(
                ERRCODE_UNDEFINED_COLUMN,
                format!(
                    "column \"{name}\" of relation \"{}\" does not exist",
                    class.relname
                ),
                None,
            ));
        };
        let number = class.columns.number(position);
        if numbers.contains(&number) {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_COLUMN,
                format!("column \"{name}\" specified more than once"),
                None,
            ));
        }
        numbers.push(number);
    }
    Ok(numbers)
}

/// The table of `class` in the schema of the engine.
fn engine_table(schema: &Schema, class: &RelationClass) -> Arc<BTreeTable> {
    let name = class.engine_name.as_deref().unwrap_or(&class.relname);
    schema
        .get_btree_table(class.relnamespace, name)
        .expect("the schema has the table of a class row")
}

/// Refuses a relation of `kind` with the error of PostgreSQL's CREATE
/// TRIGGER: only a table can have a BEFORE trigger FOR EACH ROW.
fn check_relation_kind(kind: ClassKind, name: &str) -> Result<()> {
    let wrong_kind = |message: String, detail: &str| {
        Err(sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            message,
            Some(detail.to_string()),
        ))
    };
    match kind {
        ClassKind::Table => Ok(()),
        ClassKind::View => wrong_kind(
            format!("\"{name}\" is a view"),
            "Views cannot have row-level BEFORE or AFTER triggers.",
        ),
        kind if kind.cannot_be_opened_as_table() => Err(cannot_open_relation(name, kind)),
        kind => wrong_kind(
            format!("relation \"{name}\" cannot have triggers"),
            &kind.not_supported_detail(),
        ),
    }
}

/// The function of `EXECUTE FUNCTION name()`, as PostgreSQL's
/// `LookupFuncName` finds a function without arguments. Fails as PostgreSQL
/// does when there is none, or when it does not return `trigger`.
fn trigger_function(
    conn: &Connection,
    schema: &Schema,
    (schema_name, name): &WrittenName,
) -> Result<Arc<SqlFunction>> {
    let written = match schema_name {
        Some(schema_name) => format!("{schema_name}.{name}"),
        None => name.clone(),
    };
    let must_return_trigger = || {
        sqlstate_error(
            ERRCODE_INVALID_OBJECT_DEFINITION,
            format!("function {written} must return type trigger"),
            None,
        )
    };
    // FIXME(pg-catalog): A name without a schema finds a built-in function
    // of pg_catalog before a function of a user. CREATE FUNCTION refuses the
    // name of a built-in function with the same number of parameters, so no
    // function of a user has the name. A lookup of the name in pg_proc over
    // pg_catalog and the search path together replaces this.
    if matches!(schema_name.as_deref(), None | Some("pg_catalog")) {
        let built_in = turso_pg_catalog::PG_PROC.iter().find(|function| {
            function.pronamespace == PG_CATALOG_NAMESPACE
                && function.proname == name
                && function.pronargs == 0
        });
        if let Some(built_in) = built_in {
            if built_in.prorettype == TRIGGEROID {
                return Err(not_supported(format!(
                    "a trigger that executes the built-in function {name}"
                )));
            }
            return Err(must_return_trigger());
        }
    }
    let target = PgFunctionTarget {
        schema: schema_name.clone(),
        name: name.clone(),
        argument_types: Some(Vec::new()),
    };
    let function = crate::sql_functions::find_named_function(conn, schema, &target, false)?
        .ok_or_else(|| crate::sql_functions::undefined_function(conn, schema, &target))?;
    match function {
        Function::Sql(function) if function.definition.return_type == TRIGGEROID => Ok(function),
        // No function of an extension of this build returns trigger.
        Function::Sql(_) | Function::Native(_) => Err(must_return_trigger()),
    }
}

/// Checks a DROP TRIGGER statement as PostgreSQL does, and returns the
/// trigger with its table and its data, or None when IF EXISTS skips it.
/// tursopg sends no NOTICE for what it skips.
fn check_drop<'a>(
    ctx: &CmdContext<'a>,
    stmt: &PgDropTriggerStmt,
) -> Result<Option<(&'a RelationClass, &'a Arc<Trigger>, &'a PgTriggerData)>> {
    let (conn, schema) = (ctx.connection, ctx.schema);
    let class = match find_table(conn, schema, &stmt.table, stmt.if_exists)? {
        Some(class) => class,
        // A built-in relation has no trigger.
        None => {
            return match builtin_relation(&stmt.table) {
                Some(builtin) if builtin.relkind == 'i' => {
                    Err(cannot_open_relation(builtin.relname, ClassKind::Index))
                }
                _ if stmt.if_exists => Ok(None),
                Some(builtin) => Err(undefined_trigger(&stmt.name, builtin.relname)),
                None => Err(undefined_relation(stmt.table.0.as_deref(), &stmt.table.1)),
            }
        }
    };
    let name = &class.relname;
    // PostgreSQL opens the relation as a table before it looks for the
    // trigger, also with IF EXISTS, and it cannot open an index or a composite type.
    if class.relkind.cannot_be_opened_as_table() {
        return Err(cannot_open_relation(name, class.relkind));
    }
    let Some((trigger, data)) = class.reltriggers.get(&stmt.name) else {
        if stmt.if_exists {
            return Ok(None);
        }
        return Err(undefined_trigger(&stmt.name, name));
    };
    crate::descriptions::check_owner(conn, schema, class, "relation")?;
    Ok(Some((class, trigger, data)))
}

/// The relation `name` that CREATE TRIGGER or DROP TRIGGER names, as
/// PostgreSQL finds it: in the schema of the name, or else in the first
/// schema of the search path that has a relation of the name. None when no
/// schema has one, when the first one is a relation of pg_catalog, or when
/// `if_exists` and the schema of the name does not exist. A temporary
/// relation has no class row, and tursopg refuses a trigger on it.
fn find_table<'a>(
    conn: &Arc<Connection>,
    schema: &'a Schema,
    (schema_name, name): &WrittenName,
    if_exists: bool,
) -> Result<Option<&'a RelationClass>> {
    if let Some(schema_name) = schema_name {
        if !crate::catalog::namespace_exists(conn, schema_name) {
            if if_exists {
                return Ok(None);
            }
            return Err(crate::session::undefined_schema(schema_name));
        }
        crate::namespace::acl::check_schema_usage(conn, schema_name)?;
    }
    let mut namespaces = crate::session::relation_lookup_namespaces(conn, schema_name.as_deref());
    if schema_name.is_none() && crate::session::finds_catalog_relation(conn, name) {
        // Only a temporary relation hides this relation of pg_catalog.
        namespaces.retain(|namespace| namespace.database_id() == TEMP_DB_ID);
    }
    for namespace in namespaces {
        if namespace.database_id() == TEMP_DB_ID {
            let is_temporary = conn.with_schema(TEMP_DB_ID, |temp| {
                temp.get_table(NamespaceId::ROOT, name).is_some()
                    || temp.get_view(NamespaceId::ROOT, name).is_some()
            });
            if is_temporary {
                return Err(not_supported("a trigger on a temporary relation"));
            }
            continue;
        }
        let class = class_catalog(schema)
            .filter(|_| namespace.database_id() == MAIN_DB_ID)
            .and_then(|classes| classes.get_by_relname(namespace.target.id, name));
        if class.is_some() {
            return Ok(class);
        }
    }
    Ok(None)
}

/// The relation of pg_catalog or information_schema that `table` names
/// when [`find_table`] finds no relation of a user: for a name without a
/// schema, a relation of pg_catalog. The stored pg_class has no row for
/// these relations.
fn builtin_relation((schema_name, name): &WrittenName) -> Option<&'static PgClass> {
    let namespace = match schema_name.as_deref() {
        None | Some("pg_catalog") => PG_CATALOG_NAMESPACE,
        Some("information_schema") => {
            crate::catalog::builtin_schemas()
                .find(|(_, schema_name)| *schema_name == "information_schema")?
                .0
        }
        Some(_) => return None,
    };
    turso_pg_catalog::PG_CLASS
        .iter()
        .find(|class| class.relnamespace == namespace && class.relname == name)
}

/// Checks `CREATE TRIGGER` and emits the bytecode that stores the trigger:
/// its row in `pg_trigger` and its rows in `pg_depend`.
pub(crate) fn emit_create(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    create: &PgCreateTriggerStmt,
) -> Result<()> {
    let CheckedCreate {
        class,
        function,
        columns,
        when,
    } = check_create(ctx, create)?;
    // The numbers of the columns of UPDATE OF are in `columns`.
    let event = match &create.event {
        ast::TriggerEvent::UpdateOf(_) => ast::TriggerEvent::Update,
        event => event.clone(),
    };
    let (when, when_uses) = when.unzip();
    let function_oid = function.oid;
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgTrigger>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    let argument_count =
        i64::try_from(create.arguments.len()).expect("a trigger has few arguments");
    // The trigger has no parent and no constraint, and is neither internal
    // nor deferrable. tgoldtable and tgnewtable stay NULL, and so does tgqual
    // without WHEN.
    let integers = [
        (TGRELID_COLUMN, class.oid),
        (TGPARENTID_COLUMN, 0),
        (TGFOID_COLUMN, function_oid),
        (TGTYPE_COLUMN, trigger_type(&create.event)),
        (TGISINTERNAL_COLUMN, 0),
        (TGCONSTRRELID_COLUMN, 0),
        (TGCONSTRINDID_COLUMN, 0),
        (TGCONSTRAINT_COLUMN, 0),
        (TGDEFERRABLE_COLUMN, 0),
        (TGINITDEFERRED_COLUMN, 0),
        (TGNARGS_COLUMN, argument_count),
    ];
    for (column, value) in integers {
        program.emit_int(value, row.column(column));
    }
    // A row holds each value as PostgreSQL prints it: the trigger is
    // enabled (`O`), and its tgattr is an int2vector.
    let numbers: Vec<i64> = columns.iter().map(|number| number.stored()).collect();
    let texts = [
        (TGNAME_COLUMN, create.name.clone()),
        (TGENABLED_COLUMN, "O".to_string()),
        (TGATTR_COLUMN, crate::indexes::vector_text(&numbers)),
        (TGARGS_COLUMN, stored_arguments(&create.arguments)),
    ];
    // FIXME(pg-catalog): tgqual holds the text of the typed tree of tursopg
    // ([NodeTree::encode]), where PostgreSQL has the text of its node tree.
    let tgqual = when.as_ref().map(NodeTree::encode).transpose()?;
    for (column, value) in texts
        .into_iter()
        .chain(tgqual.map(|text| (TGQUAL_COLUMN, text)))
    {
        program.emit_insn(Insn::String8 {
            value,
            dest: row.column(column),
        });
    }
    writer.insert(program, &row);
    // PostgreSQL sets relhastriggers of the table at CREATE TRIGGER, and
    // DROP TRIGGER leaves it set. A table that had a trigger has it set
    // already.
    if !class.relhastriggers {
        crate::classes::emit_set_has_triggers(program, ctx.schema, class)?;
    }
    let trigger = ObjectAddress::trigger(Oid::Register(row.rowid));
    let table = Oid::Value(class.oid);
    // As in PostgreSQL, a trigger of UPDATE OF also depends on each column of
    // its list, so DROP COLUMN of such a column fails without CASCADE.
    let column_dependencies = columns.iter().map(|number| Dependency {
        dependent: trigger,
        referenced: ObjectAddress::column(table, *number),
        kind: DependencyKind::Normal,
    });
    // As recordDependencyOnExpr does, the condition depends on each column
    // that it reads, also when UPDATE OF lists the column, and on each
    // object that it uses.
    let when_dependencies = when_uses
        .into_iter()
        .flat_map(|uses| uses.dependencies(trigger, table, DependencyKind::Normal));
    depends::emit_dependencies(
        program,
        ctx.schema,
        [
            Dependency {
                dependent: trigger,
                referenced: ObjectAddress::function(Oid::Value(function_oid)),
                kind: DependencyKind::Normal,
            },
            Dependency {
                dependent: trigger,
                referenced: ObjectAddress::relation(table),
                kind: DependencyKind::Auto,
            },
        ]
        .into_iter()
        .chain(column_dependencies)
        .chain(when_dependencies),
    )?;
    emit_catalog_apply(
        program,
        TriggerCreated {
            table_oid: class.oid,
            name: create.name.clone(),
            event,
            function_oid,
            arguments: create.arguments.to_vec(),
            columns,
            when,
        },
        vec![row.rowid],
    );
    Ok(())
}

/// Checks `DROP TRIGGER` and emits the bytecode that drops the trigger.
pub(crate) fn emit_drop(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    drop: &PgDropTriggerStmt,
) -> Result<CatalogEffect> {
    let Some((class, trigger, data)) = check_drop(ctx, drop)? else {
        return Ok(CatalogEffect::ChangesNothing);
    };
    emit_drop_trigger(program, ctx.schema, class, trigger, data)?;
    Ok(CatalogEffect::ChangesCatalog)
}

/// PostgreSQL's error of DROP TRIGGER for the trigger `trigger` that the
/// table `table` does not have.
fn undefined_trigger(trigger: &str, table: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_UNDEFINED_OBJECT,
        format!("trigger \"{trigger}\" for table \"{table}\" does not exist"),
        None,
    )
}

/// `tgtype` of a BEFORE trigger FOR EACH ROW on `event`. tursopg supports no
/// other trigger.
fn trigger_type(event: &ast::TriggerEvent) -> i64 {
    let event = match event {
        ast::TriggerEvent::Insert => TRIGGER_TYPE_INSERT,
        ast::TriggerEvent::Delete => TRIGGER_TYPE_DELETE,
        ast::TriggerEvent::Update | ast::TriggerEvent::UpdateOf(_) => TRIGGER_TYPE_UPDATE,
    };
    i64::from(TRIGGER_TYPE_ROW | TRIGGER_TYPE_BEFORE | event)
}

/// `tgargs`: each argument followed by a 0 byte, as PostgreSQL prints the
/// bytea, in hexadecimal after `\x`.
fn stored_arguments(arguments: &[String]) -> String {
    let mut bytes = Vec::new();
    for argument in arguments {
        bytes.extend_from_slice(argument.as_bytes());
        bytes.push(0);
    }
    let mut text = String::from("\\x");
    hex_encode(&bytes, &mut text);
    text
}

/// Emits the bytecode that drops the triggers that depend on one of the
/// functions with the oids `function_oids`, which the statement drops: the
/// triggers that execute one of them, and those whose WHEN condition uses
/// one.
pub(crate) fn emit_drop_triggers_of_functions(
    program: &mut ProgramBuilder,
    schema: &Schema,
    function_oids: &[i64],
) -> Result<()> {
    let Some(state) = schema_state(schema) else {
        return Ok(());
    };
    let functions: Vec<depends::Address> = function_oids
        .iter()
        .map(|oid| depends::Address::whole(i64::from(PgProc::OID), *oid))
        .collect();
    for (object, _) in state.depends.dependents(&functions).normal {
        if object.catalog_oid != i64::from(PgTrigger::OID) {
            continue;
        }
        let (class, trigger, data) = trigger_by_oid(&state.classes, object.oid)
            .expect("pg_depend names only the triggers that pg_trigger has");
        emit_drop_trigger(program, schema, class, trigger, data)?;
    }
    Ok(())
}

/// Emits the bytecode that drops `trigger`, a trigger of `class`: it deletes
/// its rows, and removes it from the schema state.
fn emit_drop_trigger(
    program: &mut ProgramBuilder,
    schema: &Schema,
    class: &RelationClass,
    trigger: &Trigger,
    data: &PgTriggerData,
) -> Result<()> {
    emit_delete_triggers(program, schema, &[data.oid])?;
    let dropped = TriggerDropped {
        table_oid: class.oid,
        name: trigger.name.clone(),
    };
    emit_catalog_apply(program, dropped, vec![]);
    Ok(())
}

/// Emits the deletion of the rows of the triggers with the oids `oids` in
/// `pg_trigger` and in `pg_depend`. tursopg refuses COMMENT ON TRIGGER, so
/// a trigger has no comment to delete.
pub(crate) fn emit_delete_triggers(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: &[i64],
) -> Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgTrigger>())?;
    for &oid in oids {
        let oid_reg = program.alloc_register();
        program.emit_int(oid, oid_reg);
        let missing = format!("{} has no row for the trigger {oid}", PgTrigger::NAME);
        let row = writer.seek_row(program, oid_reg, missing);
        writer.delete(program, &row);
    }
    depends::emit_delete_dependencies_of(program, schema, i64::from(PgTrigger::OID), oids)
}

/// The trigger with the oid `oid` in `classes`, with its table and its data.
pub(crate) fn trigger_by_oid(
    classes: &ClassCatalog,
    oid: i64,
) -> Option<(&RelationClass, &Arc<Trigger>, &PgTriggerData)> {
    classes.classes().find_map(|class| {
        let (trigger, data) = class.reltriggers.iter().find(|(_, data)| data.oid == oid)?;
        Some((class, trigger, data))
    })
}

/// The row of pg_trigger of the trigger with the oid `oid` in `classes`, as
/// `pg_get_triggerdef` reads it.
pub(crate) fn trigger_row(classes: &ClassCatalog, oid: i64) -> Option<TriggerRow> {
    let (class, trigger, data) = trigger_by_oid(classes, oid)?;
    let oid = |oid: i64| u32::try_from(oid).expect("an oid has 32 bits");
    Some(TriggerRow {
        tgname: trigger.name.clone(),
        tgrelid: oid(class.oid),
        tgfoid: oid(data.function_oid),
        tgtype: i16::try_from(trigger_type(&trigger.event)).expect("tgtype has 16 bits"),
        tgattr: data
            .columns
            .iter()
            .map(|number| i16::try_from(number.stored()).expect("a column number has 16 bits"))
            .collect(),
        tgargs: data.arguments.clone(),
        tgqual: data.when.clone(),
    })
}

/// A trigger that CREATE TRIGGER inserted. The instruction's value is the
/// oid that the trigger got.
#[derive(Debug)]
struct TriggerCreated {
    table_oid: i64,
    name: String,
    event: ast::TriggerEvent,
    function_oid: i64,
    arguments: Vec<String>,
    /// `tgattr`.
    columns: Vec<AttrNumber>,
    /// `tgqual`.
    when: Option<NodeTree>,
}

impl CatalogApply for TriggerCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let [Value::Numeric(Numeric::Integer(oid))] = values else {
            return Err(LimboError::InternalError(format!(
                "CREATE TRIGGER read back {values:?} where the oid of the trigger was written"
            )));
        };
        let data = PgTriggerData {
            oid: *oid,
            table_oid: self.table_oid,
            function_oid: self.function_oid,
            arguments: self.arguments.clone(),
            columns: self.columns.clone(),
            when: self.when.clone(),
        };
        change_schema_state(schema, |state| {
            let classes = Arc::make_mut(&mut state.classes);
            classes.change_triggers(self.table_oid, |triggers, table| {
                triggers.push(self.name.clone(), self.event.clone(), data, table)
            });
            Ok(())
        })
    }
}

/// A trigger that DROP TRIGGER, DROP FUNCTION or DROP SCHEMA deleted.
#[derive(Debug)]
struct TriggerDropped {
    table_oid: i64,
    name: String,
}

impl CatalogApply for TriggerDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            let classes = Arc::make_mut(&mut state.classes);
            classes.change_triggers(self.table_oid, |triggers, _| triggers.remove(&self.name));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(tgtype: i64, count: i64, arguments: &str) -> Vec<Value> {
        row_with_columns(tgtype, count, arguments, "")
    }

    /// A row of a trigger without WHEN whose `tgattr` is `columns`.
    fn row_with_columns(tgtype: i64, count: i64, arguments: &str, columns: &str) -> Vec<Value> {
        vec![
            Value::from_i64(16390),
            Value::from_i64(16384),
            Value::build_text("tr"),
            Value::from_i64(16385),
            Value::from_i64(tgtype),
            Value::from_i64(count),
            Value::build_text(arguments.to_string()),
            Value::build_text(columns.to_string()),
            Value::Null,
        ]
    }

    /// A row of an INSERT trigger whose `tgqual` is `when`.
    fn row_with_when(when: Value) -> Vec<Value> {
        let mut row = row(7, 0, "\\x");
        *row.last_mut().expect("a row has tgqual") = when;
        row
    }

    /// The tgqual of `WHEN (new.a > 1)`, where `a` is the column 1 of type
    /// int4.
    const NEW_A_ABOVE_1: &str = "(1 [0] <Typed <Op 521 147 [2 <Typed <Param (3 <Numbered>) (23 -1) 0>> <Typed <Const <Integer 1> (23 -1) 0>>] 16 0 0>>)";

    #[test]
    fn a_row_reads_back_as_the_trigger_that_was_written() {
        let arguments = ["a".to_string(), "it's".to_string(), String::new()];
        let stored = stored_arguments(&arguments);
        assert_eq!(stored, "\\x6100697427730000");

        let (table_oid, name, event, data) = trigger_from_row(&row(19, 3, &stored)).unwrap();

        assert_eq!(table_oid, 16384);
        assert_eq!(name, "tr");
        assert_eq!(event, ast::TriggerEvent::Update);
        assert_eq!(data.oid, 16390);
        assert_eq!(data.function_oid, 16385);
        assert_eq!(data.arguments, arguments);
        assert!(data.columns.is_empty());
    }

    #[test]
    fn a_row_of_update_of_reads_back_its_columns_in_their_order() {
        let numbers = [3, 1].map(|number| AttrNumber::from_stored(number).unwrap());
        let stored = crate::indexes::vector_text(&numbers.map(AttrNumber::stored));
        assert_eq!(stored, "3 1");

        let (_, _, event, data) =
            trigger_from_row(&row_with_columns(19, 0, "\\x", &stored)).unwrap();

        assert_eq!(event, ast::TriggerEvent::Update);
        assert_eq!(data.columns, numbers);
    }

    #[test]
    fn a_row_with_when_reads_back_its_condition() {
        let (_, _, _, data) = trigger_from_row(&row(7, 0, "\\x")).unwrap();
        assert!(data.when.is_none());

        let (_, _, _, data) =
            trigger_from_row(&row_with_when(Value::build_text(NEW_A_ABOVE_1))).unwrap();
        let when = data.when.expect("the row has tgqual");
        assert_eq!(when.encode().unwrap(), NEW_A_ABOVE_1);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            // An AFTER trigger, and a trigger FOR EACH STATEMENT.
            row(5, 0, "\\x"),
            row(6, 0, "\\x"),
            // tgnargs is not the number of arguments in tgargs.
            row(7, 1, "\\x"),
            // An argument without its 0 byte, and one that is not UTF-8.
            row(7, 1, "\\x61"),
            row(7, 1, "\\xff00"),
            // Text that is not a bytea in hexadecimal.
            row(7, 0, ""),
            row(7, 1, "\\x610"),
            row(7, 1, "\\x6g00"),
            // A column of an INSERT trigger, a column named twice, and text
            // that is not the numbers of columns.
            row_with_columns(7, 0, "\\x", "1"),
            row_with_columns(19, 0, "\\x", "1 2 1"),
            row_with_columns(19, 0, "\\x", "0"),
            row_with_columns(19, 0, "\\x", "-1"),
            row_with_columns(19, 0, "\\x", "1,2"),
            // A tgqual that is not the text of a tree, or not text.
            row_with_when(Value::build_text("(1 [0] <Typed")),
            row_with_when(Value::from_i64(1)),
        ] {
            assert!(
                matches!(trigger_from_row(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        let mut no_oid = row(7, 0, "\\x");
        no_oid[0] = Value::from_i64(0);
        assert!(trigger_from_row(&no_oid).is_err());
        let mut no_columns = row(7, 0, "\\x");
        no_columns.pop();
        assert!(trigger_from_row(&no_columns).is_err());
        assert!(trigger_from_row(&row(11, 0, "\\x")).is_ok());
    }
}
