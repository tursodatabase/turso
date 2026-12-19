//! Triggers that execute a trigger function: the rows of `pg_trigger`.
//!
//! `pg_trigger` is a catalog of [`crate::catalog_table`]. `CREATE TRIGGER`
//! inserts a row in its stored table with the next oid of the database, and
//! two rows in `pg_depend`: the trigger depends on its function, and goes
//! away with its table. `DROP TRIGGER` deletes these rows, and so does a
//! statement that drops the table or the function. The load of the schema
//! state reads the rows and gives each table its triggers.
//!
//! The schema state keeps each trigger as one `Arc<Trigger>` of core, with a
//! [`PgTriggerData`]. Core knows a trigger by its `Arc`, so the state gives
//! the same `Arc` at each call of [`turso_core::Dialect::table_triggers`].
//!
//! A statement that fires such a trigger runs the body that
//! [`crate::plpgsql`] compiles from the trigger function.

use std::sync::Arc;

use turso_core::ast;
use turso_core::namespace::NamespaceId;
use turso_core::schema::{BTreeTable, RelationKind, Schema, Trigger};
use turso_core::{
    CatalogApply, CmdContext, Connection, CreateFunctionTrigger, DropFunctionTrigger, Insn,
    LimboError, Numeric, ProgramBuilder, Result, Value, MAIN_DB_ID, TEMP_DB_ID,
};
use turso_pg_catalog::errcodes::{
    ERRCODE_DUPLICATE_OBJECT, ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_OBJECT_DEFINITION,
    ERRCODE_UNDEFINED_OBJECT, ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_catalog::{CatalogTable, PgClass, PgTrigger};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::translator::{qualified_function_name, PgFunctionTarget};
use turso_pg_parser::triggers::{
    PgCreateTriggerStmt, PgDropTriggerStmt, WrittenName, TRIGGER_TYPE_BEFORE, TRIGGER_TYPE_DELETE,
    TRIGGER_TYPE_INSERT, TRIGGER_TYPE_ROW, TRIGGER_TYPE_UPDATE,
};

use crate::catalog::schema_name_of;
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::classes::{class_catalog, relation_kind_of_letter, RelationClass};
use crate::depends::{self, Dependency, DependencyKind, ObjectAddress, Oid};
use crate::descriptions::undefined_relation;
use crate::error::{not_supported, sqlstate_error};
use crate::functions::ruleutils::simple_quote_literal;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};
use crate::sql_functions::{qualified_name, SqlFunction};

const TGRELID_COLUMN: usize = 1;
const TGPARENTID_COLUMN: usize = 2;
const TGNAME_COLUMN: usize = 3;
const TGFOID_COLUMN: usize = 4;
const TGTYPE_COLUMN: usize = 5;
const TGENABLED_COLUMN: usize = 6;
const TGISINTERNAL_COLUMN: usize = 7;
const TGCONSTRRELID_COLUMN: usize = 8;
const TGCONSTRINDID_COLUMN: usize = 9;
const TGCONSTRAINT_COLUMN: usize = 10;
const TGDEFERRABLE_COLUMN: usize = 11;
const TGINITDEFERRED_COLUMN: usize = 12;
const TGNARGS_COLUMN: usize = 13;
const TGATTR_COLUMN: usize = 14;
const TGARGS_COLUMN: usize = 15;

/// The oid of the pseudo-type `trigger` in `pg_type`.
const TRIGGER_TYPE_OID: u32 = 2279;

/// What `pg_trigger` keeps for a trigger, beside what core reads.
#[derive(Debug, Clone)]
pub(crate) struct PgTriggerData {
    pub(crate) oid: i64,
    /// `tgfoid`: the trigger function.
    function_oid: i64,
    /// `tgargs`: the arguments that the trigger gives the function.
    arguments: Vec<String>,
}

impl PgTriggerData {
    /// The data of `trigger`, None for a trigger of `sqlite_schema`.
    pub(crate) fn of(trigger: &Trigger) -> Option<&Self> {
        trigger.catalog_data().downcast_ref()
    }

    /// The trigger function of the trigger in `schema`, the schema whose
    /// state has the trigger. DROP FUNCTION does not drop a function that a
    /// trigger executes, so only a damaged catalog has a trigger without its
    /// function.
    pub(crate) fn function<'a>(&self, schema: &'a Schema) -> Result<&'a Arc<SqlFunction>> {
        schema_state(schema)
            .and_then(|state| {
                state
                    .functions
                    .iter()
                    .find(|function| function.oid == self.function_oid)
            })
            .ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "the trigger {} of {} executes the function {}, which does not exist",
                    self.oid,
                    PgTrigger::NAME,
                    self.function_oid
                ))
            })
    }

    /// The table of the trigger in `schema`, the schema whose state has the
    /// trigger.
    pub(crate) fn table(&self, schema: &Schema) -> Arc<BTreeTable> {
        stored_triggers(schema)
            .find(|(_, _, data)| data.oid == self.oid)
            .and_then(|(class, _, _)| {
                schema.get_btree_table(class.relnamespace, class.engine_name.as_deref()?)
            })
            .expect("the schema state of a trigger has the table of the trigger")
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
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<Trigger>> {
        self.0.iter()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The trigger named `name`. A name is unique on a table.
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<Trigger>> {
        self.0.iter().find(|trigger| trigger.name == name)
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
        for trigger in &self.0 {
            let data = PgTriggerData::of(trigger).expect("a trigger of pg_trigger has its data");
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

/// The query that reads the rows of the stored table of `pg_trigger` in the
/// order of their oids, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgTrigger::NAME)
        .then(|| {
            format!(
                "SELECT oid, tgrelid, tgname, tgfoid, tgtype, tgnargs, tgargs FROM {} ORDER BY oid",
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
    let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(table_oid)), Value::Text(name), Value::Numeric(Numeric::Integer(function_oid)), Value::Numeric(Numeric::Integer(tgtype)), Value::Numeric(Numeric::Integer(count)), Value::Blob(arguments)] =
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
    let arguments = parse_arguments(arguments.as_slice())
        .filter(|arguments| i64::try_from(arguments.len()).ok() == Some(*count))
        .ok_or_else(corrupt)?;
    let data = PgTriggerData {
        oid: *oid,
        function_oid: *function_oid,
        arguments,
    };
    Ok((*table_oid, name.as_str().to_string(), event, data))
}

/// Reads back what [`stored_arguments`] wrote. None when it is not valid.
fn parse_arguments(mut bytes: &[u8]) -> Option<Vec<String>> {
    let mut arguments = Vec::new();
    while !bytes.is_empty() {
        let end = bytes.iter().position(|byte| *byte == 0)?;
        arguments.push(String::from_utf8(bytes[..end].to_vec()).ok()?);
        bytes = &bytes[end + 1..];
    }
    Some(arguments)
}

/// Checks a CREATE TRIGGER statement as PostgreSQL does, and returns the
/// engine's statement that stores the trigger. As in PostgreSQL, the checks
/// are of the kind of the relation, the privileges, the function and then
/// the name.
pub(crate) fn create_statement(
    conn: &Arc<Connection>,
    stmt: &PgCreateTriggerStmt,
) -> Result<ast::Stmt> {
    let schema = conn.current_schema();
    let Some(class) = find_table(conn, &schema, &stmt.table, false)? else {
        let builtin = builtin_relation(&stmt.table)
            .ok_or_else(|| undefined_relation(stmt.table.0.as_deref(), &stmt.table.1))?;
        let kind = relation_kind_of_letter(&builtin.relkind.to_string())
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
            &schema,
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
    let function = trigger_function(conn, &schema, &stmt.function)?;
    // A trigger of sqlite_schema, which a test build creates, counts too.
    let has_sqlite_trigger = schema
        .get_triggers_for_table(class.relnamespace, engine_name)
        .any(|trigger| trigger.name == stmt.name);
    if class.reltriggers.get(&stmt.name).is_some() || has_sqlite_trigger {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!(
                "trigger \"{}\" for relation \"{name}\" already exists",
                stmt.name
            ),
            None,
        ));
    }
    Ok(ast::Stmt::CreateFunctionTrigger {
        trigger_name: ast::Name::exact(stmt.name.clone()),
        time: ast::TriggerTime::Before,
        event: stmt.event.clone(),
        tbl_name: qualified_name(schema_name_of(&schema, class.relnamespace), name),
        function: qualified_name(schema_name_of(&schema, function.namespace), &function.name),
        arguments: stmt.arguments.clone(),
    })
}

/// Refuses a relation of `kind` with the error of PostgreSQL's CREATE
/// TRIGGER: only a table can have a BEFORE trigger FOR EACH ROW.
fn check_relation_kind(kind: RelationKind, name: &str) -> Result<()> {
    let wrong_kind = |message: String, detail: &str| {
        Err(sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            message,
            Some(detail.to_string()),
        ))
    };
    match kind {
        RelationKind::Table => Ok(()),
        RelationKind::View => wrong_kind(
            format!("\"{name}\" is a view"),
            "Views cannot have row-level BEFORE or AFTER triggers.",
        ),
        RelationKind::Index => Err(cannot_open_index(name)),
        kind => wrong_kind(
            format!("relation \"{name}\" cannot have triggers"),
            &format!("This operation is not supported for {}s.", kind.name()),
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
    let in_catalog = schema_name.as_deref() == Some("pg_catalog");
    // FIXME(pg-catalog): A name without a schema finds a built-in function
    // of pg_catalog before a function of a user. CREATE FUNCTION refuses the
    // name of a built-in function with the same number of parameters, so no
    // function of a user has the name. A lookup of the name in pg_proc over
    // pg_catalog and the search path together replaces this.
    if schema_name.is_none() || in_catalog {
        let built_in = turso_pg_catalog::PG_PROC.iter().find(|function| {
            function.pronamespace == crate::procs::PG_CATALOG
                && function.proname == name
                && function.pronargs == 0
        });
        if let Some(built_in) = built_in {
            if built_in.prorettype == TRIGGER_TYPE_OID {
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
    let function = if in_catalog {
        None
    } else {
        crate::sql_functions::find_named_function(conn, schema, &target, false)?
    };
    let function =
        function.ok_or_else(|| crate::sql_functions::undefined_function(conn, &target))?;
    if function.definition()?.return_type != "trigger" {
        return Err(must_return_trigger());
    }
    Ok(function)
}

/// Checks a DROP TRIGGER statement as PostgreSQL does, and returns the
/// engine's statement that drops the trigger, or None when IF EXISTS skips
/// it. tursopg sends no NOTICE for what it skips.
pub(crate) fn drop_statement(
    conn: &Arc<Connection>,
    stmt: &PgDropTriggerStmt,
) -> Result<Option<ast::Stmt>> {
    let schema = conn.current_schema();
    let class = match find_table(conn, &schema, &stmt.table, stmt.if_exists)? {
        Some(class) => class,
        // A built-in relation has no trigger.
        None => {
            return match builtin_relation(&stmt.table) {
                Some(builtin) if builtin.relkind == 'i' => Err(cannot_open_index(builtin.relname)),
                _ if stmt.if_exists => Ok(None),
                Some(builtin) => Err(undefined_trigger(&stmt.name, builtin.relname)),
                None => Err(undefined_relation(stmt.table.0.as_deref(), &stmt.table.1)),
            }
        }
    };
    let name = &class.relname;
    // PostgreSQL opens the relation as a table before it looks for the
    // trigger, also with IF EXISTS, and it cannot open an index.
    if class.relkind == RelationKind::Index {
        return Err(cannot_open_index(name));
    }
    if class.reltriggers.get(&stmt.name).is_none() {
        // The trigger of sqlite_schema that a test build creates keeps the
        // refusal of DROP TRIGGER that it had before tursopg stored triggers.
        let engine_name = class.engine_name.as_deref().unwrap_or(name);
        if schema
            .get_triggers_for_table(class.relnamespace, engine_name)
            .any(|trigger| trigger.name == stmt.name)
        {
            return Err(not_supported("DROP TRIGGER"));
        }
        if stmt.if_exists {
            return Ok(None);
        }
        return Err(undefined_trigger(&stmt.name, name));
    }
    if !conn.current_role_is_superuser()
        && !crate::roles::schema_roles(&schema)
            .has_privileges_of(conn.current_role(), class.relowner)
    {
        return Err(sqlstate_error(
            ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("must be owner of relation {name}"),
            None,
        ));
    }
    Ok(Some(ast::Stmt::DropFunctionTrigger {
        trigger_name: ast::Name::exact(stmt.name.clone()),
        tbl_name: qualified_name(schema_name_of(&schema, class.relnamespace), name),
    }))
}

/// PostgreSQL's error of CREATE TRIGGER and DROP TRIGGER for the index
/// `name`, which it cannot open as a table.
fn cannot_open_index(name: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("cannot open relation \"{name}\""),
        Some("This operation is not supported for indexes.".to_string()),
    )
}

/// The relation `name` that CREATE TRIGGER or DROP TRIGGER names, as
/// PostgreSQL finds it: in the schema of the name, or else in the first
/// schema of the search path that has a relation of the name. None when no
/// schema has one, or when `if_exists` and the schema of the name does not
/// exist. A temporary relation has no class row, and tursopg refuses a
/// trigger on it.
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
    for namespace in crate::session::relation_lookup_namespaces(conn, schema_name.as_deref()) {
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
/// when no relation of a user has its name: for a name without a schema, a
/// relation of pg_catalog. The stored pg_class has no row for these
/// relations.
fn builtin_relation((schema_name, name): &WrittenName) -> Option<&'static PgClass> {
    let namespace = match schema_name.as_deref() {
        None | Some("pg_catalog") => crate::procs::PG_CATALOG,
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

/// Emits the bytecode that stores the trigger of `CREATE TRIGGER`: its row
/// in `pg_trigger` and its rows in `pg_depend`. The frontend checked the
/// statement before it gave it to the engine.
pub(crate) fn emit_create(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    create: &CreateFunctionTrigger<'_>,
) -> Result<()> {
    assert!(
        create.time == ast::TriggerTime::Before,
        "the frontend gives the catalog only BEFORE triggers"
    );
    let class = stored_table(ctx, create.table)?;
    let function_namespace = schema_namespace_of(ctx.connection, create.function)?;
    let function_oid = schema_state(ctx.schema)
        .and_then(|state| {
            state
                .functions
                .get(function_namespace, create.function.name.as_str(), 0)
        })
        .ok_or_else(|| {
            LimboError::InternalError(format!("no trigger function {}", create.function))
        })?
        .oid;
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgTrigger>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    let argument_count =
        i64::try_from(create.arguments.len()).expect("a trigger has few arguments");
    // The trigger has no parent and no constraint, and is neither internal
    // nor deferrable. tgqual, tgoldtable and tgnewtable stay NULL.
    let integers = [
        (TGRELID_COLUMN, class.oid),
        (TGPARENTID_COLUMN, 0),
        (TGFOID_COLUMN, function_oid),
        (TGTYPE_COLUMN, trigger_type(create.event)),
        (TGENABLED_COLUMN, i64::from(b'O')),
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
    program.emit_insn(Insn::String8 {
        value: create.name.as_str().to_string(),
        dest: row.column(TGNAME_COLUMN),
    });
    let blobs = [
        (TGATTR_COLUMN, crate::pg_type::int2vector_value(&[])),
        (
            TGARGS_COLUMN,
            Value::from_slice(&stored_arguments(create.arguments))?,
        ),
    ];
    for (column, value) in blobs {
        let Value::Blob(value) = value else {
            unreachable!("an int2vector and a bytea are stored as blobs");
        };
        program.emit_insn(Insn::Blob {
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
    depends::emit_dependencies(
        program,
        ctx.schema,
        [
            Dependency {
                dependent: trigger,
                referenced: ObjectAddress::function(function_oid),
                kind: DependencyKind::Normal,
            },
            Dependency {
                dependent: trigger,
                referenced: ObjectAddress::relation(Oid::Value(class.oid)),
                kind: DependencyKind::Auto,
            },
        ],
    )?;
    emit_catalog_apply(
        program,
        TriggerCreated {
            table_oid: class.oid,
            name: create.name.as_str().to_string(),
            event: create.event.clone(),
            function_oid,
            arguments: create.arguments.to_vec(),
        },
        vec![row.rowid],
    );
    Ok(())
}

/// Emits the bytecode that drops the trigger of `DROP TRIGGER`. Fails when
/// the trigger does not exist.
pub(crate) fn emit_drop(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    drop: &DropFunctionTrigger<'_>,
) -> Result<()> {
    let class = stored_table(ctx, drop.table)?;
    let trigger = class
        .reltriggers
        .get(drop.name.as_str())
        .ok_or_else(|| undefined_trigger(drop.name.as_str(), &class.relname))?;
    emit_drop_trigger(program, ctx.schema, class, trigger)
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

/// The table of the main database that `name` names, with the schema that
/// the frontend found it in.
fn stored_table<'a>(ctx: &CmdContext<'a>, name: &ast::QualifiedName) -> Result<&'a RelationClass> {
    let namespace = schema_namespace_of(ctx.connection, name)?;
    class_catalog(ctx.schema)
        .and_then(|classes| classes.get_by_relname(namespace, name.name.as_str()))
        .filter(|class| class.relkind == RelationKind::Table)
        .ok_or_else(|| undefined_relation(None, name.name.as_str()))
}

/// The namespace of the schema of `name`, a name that the frontend gives
/// with its schema.
fn schema_namespace_of(conn: &Connection, name: &ast::QualifiedName) -> Result<NamespaceId> {
    let schema = name
        .namespace
        .as_ref()
        .expect("the frontend names the schema of each object of a trigger")
        .as_str();
    crate::sql_functions::schema_namespace(schema, conn.qualifier(schema))
}

/// `tgtype` of a BEFORE trigger FOR EACH ROW on `event`. tursopg supports no
/// other trigger.
fn trigger_type(event: &ast::TriggerEvent) -> i64 {
    let event = match event {
        ast::TriggerEvent::Insert => TRIGGER_TYPE_INSERT,
        ast::TriggerEvent::Delete => TRIGGER_TYPE_DELETE,
        ast::TriggerEvent::Update => TRIGGER_TYPE_UPDATE,
        ast::TriggerEvent::UpdateOf(_) => unreachable!("tursopg refuses UPDATE OF in a trigger"),
    };
    i64::from(TRIGGER_TYPE_ROW | TRIGGER_TYPE_BEFORE | event)
}

/// `tgargs`: each argument followed by a 0 byte.
fn stored_arguments(arguments: &[String]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for argument in arguments {
        bytes.extend_from_slice(argument.as_bytes());
        bytes.push(0);
    }
    bytes
}

/// Emits the bytecode that drops the triggers that execute one of the
/// functions with the oids `function_oids`, which the statement drops.
pub(crate) fn emit_drop_triggers_of_functions(
    program: &mut ProgramBuilder,
    schema: &Schema,
    function_oids: &[i64],
) -> Result<()> {
    for (class, trigger, data) in stored_triggers(schema) {
        if function_oids.contains(&data.function_oid) {
            emit_drop_trigger(program, schema, class, trigger)?;
        }
    }
    Ok(())
}

/// Emits the bytecode that drops `trigger`, a trigger of `class`: it deletes
/// its rows, and removes it from the schema state.
fn emit_drop_trigger(
    program: &mut ProgramBuilder,
    schema: &Schema,
    class: &RelationClass,
    trigger: &Arc<Trigger>,
) -> Result<()> {
    let data = PgTriggerData::of(trigger).expect("a trigger of pg_trigger has its data");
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

/// The triggers that execute the function with the oid `function_oid`, as
/// PostgreSQL names them in an error, such as `trigger tr on table t`, in the
/// order of their oids.
pub(crate) fn triggers_of_function(conn: &Connection, function_oid: i64) -> Vec<String> {
    let schema = conn.current_schema();
    let mut triggers: Vec<(i64, String)> = stored_triggers(&schema)
        .filter(|(_, _, data)| data.function_oid == function_oid)
        .map(|(class, trigger, data)| {
            let table = crate::catalog::regclass_text(conn, class.oid);
            (
                data.oid,
                format!("trigger {} on table {table}", trigger.name),
            )
        })
        .collect();
    // PostgreSQL lists them in the order in which they were created.
    triggers.sort_unstable_by_key(|(oid, _)| *oid);
    triggers.into_iter().map(|(_, trigger)| trigger).collect()
}

/// `pg_get_triggerdef`: the CREATE TRIGGER statement of the trigger with the
/// oid `oid`, as PostgreSQL's `pg_get_triggerdef_worker` writes it. The table
/// has its schema, or with `pretty` only when the search path does not find
/// the table. None when no trigger has the oid.
pub(crate) fn trigger_definition(conn: &Connection, oid: i64, pretty: bool) -> Option<String> {
    let schema = conn.current_schema();
    let (class, trigger, data) = stored_triggers(&schema).find(|(_, _, data)| data.oid == oid)?;
    let time = match trigger.time {
        ast::TriggerTime::Before => "BEFORE",
        ast::TriggerTime::After => "AFTER",
        ast::TriggerTime::InsteadOf => "INSTEAD OF",
    };
    let event = match trigger.event {
        ast::TriggerEvent::Insert => "INSERT",
        ast::TriggerEvent::Delete => "DELETE",
        ast::TriggerEvent::Update => "UPDATE",
        ast::TriggerEvent::UpdateOf(_) => unreachable!("tursopg refuses UPDATE OF in a trigger"),
    };
    let table = if pretty {
        crate::catalog::regclass_text(conn, class.oid)
    } else {
        format!(
            "{}.{}",
            quote_identifier(schema.namespace_name(class.relnamespace)?),
            quote_identifier(&class.relname)
        )
    };
    let function = data.function(&schema).ok()?;
    let function_name =
        qualified_function_name(schema.namespace_name(function.namespace)?, &function.name);
    let function = crate::sql_functions::printed_call(conn, &function_name, 0)?.name;
    let mut arguments = String::new();
    for (i, argument) in data.arguments.iter().enumerate() {
        if i > 0 {
            arguments.push_str(", ");
        }
        simple_quote_literal(&mut arguments, argument);
    }
    // Trigger::of_catalog makes only triggers FOR EACH ROW.
    Some(format!(
        "CREATE TRIGGER {} {time} {event} ON {table} FOR EACH ROW EXECUTE FUNCTION {function}({arguments})",
        quote_identifier(&trigger.name),
    ))
}

/// Each trigger of `pg_trigger` in `schema`, with its table and its data.
fn stored_triggers(
    schema: &Schema,
) -> impl Iterator<Item = (&RelationClass, &Arc<Trigger>, &PgTriggerData)> {
    let classes = class_catalog(schema)
        .into_iter()
        .flat_map(|classes| classes.classes());
    classes.flat_map(|class| {
        class.reltriggers.iter().map(move |trigger| {
            let data = PgTriggerData::of(trigger).expect("a trigger of pg_trigger has its data");
            (class, trigger, data)
        })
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
            function_oid: self.function_oid,
            arguments: self.arguments.clone(),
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

    fn row(tgtype: i64, count: i64, arguments: &[u8]) -> Vec<Value> {
        vec![
            Value::from_i64(16390),
            Value::from_i64(16384),
            Value::build_text("tr"),
            Value::from_i64(16385),
            Value::from_i64(tgtype),
            Value::from_i64(count),
            Value::from_slice(arguments).unwrap(),
        ]
    }

    #[test]
    fn a_row_reads_back_as_the_trigger_that_was_written() {
        let arguments = ["a".to_string(), "it's".to_string(), String::new()];
        let stored = stored_arguments(&arguments);
        assert_eq!(stored, b"a\0it's\0\0");

        let (table_oid, name, event, data) = trigger_from_row(&row(19, 3, &stored)).unwrap();

        assert_eq!(table_oid, 16384);
        assert_eq!(name, "tr");
        assert_eq!(event, ast::TriggerEvent::Update);
        assert_eq!(data.oid, 16390);
        assert_eq!(data.function_oid, 16385);
        assert_eq!(data.arguments, arguments);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            // An AFTER trigger, and a trigger FOR EACH STATEMENT.
            row(5, 0, b""),
            row(6, 0, b""),
            // tgnargs is not the number of arguments in tgargs.
            row(7, 1, b""),
            // An argument without its 0 byte, and one that is not UTF-8.
            row(7, 1, b"a"),
            row(7, 1, b"\xff\0"),
        ] {
            assert!(
                matches!(trigger_from_row(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        let mut no_oid = row(7, 0, b"");
        no_oid[0] = Value::from_i64(0);
        assert!(trigger_from_row(&no_oid).is_err());
        assert!(trigger_from_row(&row(11, 0, b"")).is_ok());
    }
}
