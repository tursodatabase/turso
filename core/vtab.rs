use crate::alloc::{TryClone, TursoAllocExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::ast;
use crate::pragma::{PragmaVirtualTable, PragmaVirtualTableCursor};
use crate::schema::{Column, FromDefinitionFlags};
use crate::sync::atomic::{AtomicPtr, AtomicU64, Ordering};
use crate::sync::{Arc, RwLock, Weak};
use crate::types::IOResultOr;
use crate::vdbe::Register;
use crate::{Connection, IOResult, LimboError, SymbolTable, Value};
use std::ffi::c_void;
use std::ptr::NonNull;
use turso_ext::{ConstraintInfo, IndexInfo, OrderByInfo, ResultCode, VTabKind, VTabModuleImpl};

#[derive(Debug, Clone)]
pub(crate) enum VirtualTableType {
    Pragma(PragmaVirtualTable),
    External(crate::ext::ExtensionTable),
    Internal(Arc<RwLock<dyn InternalVirtualTable>>),
    /// The functions of a FROM item in PostgreSQL, such as
    /// `SELECT * FROM ROWS FROM (generate_series(1, 3), unnest(a))`.
    Function(Arc<FunctionScan>),
}

#[derive(Clone, Debug)]
pub struct VirtualTable {
    pub(crate) name: String,
    pub columns: Vec<Column>,
    /// Whether the columns have the types that their declarations name, as the columns of a STRICT table do.
    pub(crate) strict: bool,
    pub(crate) kind: VTabKind,
    pub(crate) vtab_type: VirtualTableType,
    // identifier to tie a cursor to a specific instantiated virtual table instance
    pub(crate) vtab_id: u64,
    /// Whether `DROP TABLE` may remove this table from its schema.
    pub(crate) is_droppable: bool,
    // Whether this virtual table is safe to use from within triggers and views.
    // Corresponds to SQLite's SQLITE_VTAB_INNOCUOUS flag.
    pub innocuous: bool,
    /// The rules that compare the names of the columns.
    pub(crate) ident_rules: &'static dyn crate::schema::ident::IdentRules,
}

impl VirtualTable {
    pub(crate) fn id(&self) -> u64 {
        self.vtab_id
    }
    pub(crate) fn readonly(&self) -> bool {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => true,
            VirtualTableType::External(table) => table.readonly(),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => true,
        }
    }

    /// Wrap an `InternalVirtualTable` implementation so it can appear in a
    /// `Schema`'s catalog. The table's `name()` becomes the catalog name and
    /// its `columns()` give the column metadata.
    pub(crate) fn wrap_internal_table<T>(
        table: T,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
    ) -> crate::Result<Arc<VirtualTable>>
    where
        T: InternalVirtualTable + 'static,
    {
        let name = table.name();
        let columns = table.columns();
        Ok(Arc::new(Self::new_internal(
            name,
            &columns,
            VTabKind::TableValuedFunction,
            Arc::new(RwLock::new(table)),
            ident_rules,
        )?))
    }

    /// Build a virtual table of kind `kind` around an [`InternalVirtualTable`]
    /// implementation.
    fn new_internal(
        name: String,
        columns: &[ast::ColumnDefinition],
        kind: VTabKind,
        table: Arc<RwLock<dyn InternalVirtualTable>>,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
    ) -> crate::Result<Self> {
        Ok(VirtualTable {
            columns: Self::columns_from_definitions(&name, columns, None)?,
            name,
            strict: false,
            kind,
            vtab_type: VirtualTableType::Internal(table),
            vtab_id: 0,
            is_droppable: false,
            innocuous: true,
            ident_rules,
        })
    }

    pub(crate) fn function(
        dialect: &dyn crate::dialect::Dialect,
        name: &str,
        syms: &SymbolTable,
    ) -> crate::Result<Arc<VirtualTable>> {
        Self::function_of_module(dialect, name, syms.vtab_modules.get(name))
    }

    /// The table-valued function `name` of `module`, which the symbol table does not have: an
    /// overlay of the stored table with that name ([`crate::OpenOptions::table_overlay`]), or a
    /// function of a namespace ([`crate::OpenOptions::namespace_function`]).
    pub(crate) fn of_module(
        dialect: &dyn crate::dialect::Dialect,
        name: &str,
        module: &Arc<crate::ext::VTabImpl>,
    ) -> crate::Result<Arc<VirtualTable>> {
        Self::function_of_module(dialect, name, Some(module))
    }

    fn function_of_module(
        dialect: &dyn crate::dialect::Dialect,
        name: &str,
        module: Option<&Arc<crate::ext::VTabImpl>>,
    ) -> crate::Result<Arc<VirtualTable>> {
        let (vtab_type, schema) = if module.is_some() {
            crate::ext::create_virtual_table(
                name,
                module,
                Vec::new(),
                VTabKind::TableValuedFunction,
            )?
        } else {
            return Err(LimboError::ParseError(format!(
                "No such table-valued function: {name}"
            )));
        };

        let (columns, strict) = Self::resolve_columns(dialect, name, schema)?;
        let vtab = VirtualTable {
            name: name.to_owned(),
            columns,
            strict,
            kind: VTabKind::TableValuedFunction,
            vtab_type,
            vtab_id: 0,
            is_droppable: false,
            innocuous: module.is_some_and(|module| module.implementation.innocuous()),
            ident_rules: dialect.ident_rules(),
        };
        Ok(Arc::new(vtab))
    }

    /// Whether the overlay has the columns of `stored`, its stored table: the
    /// same names in the same order, and after them only HIDDEN columns.
    /// See [`crate::OpenOptions::table_overlay`].
    pub(crate) fn has_columns_of(&self, stored: &crate::schema::BTreeTable) -> bool {
        let stored_columns = stored.columns();
        self.columns.len() >= stored_columns.len()
            && self
                .columns
                .iter()
                .zip(stored_columns)
                .all(|(overlay, stored)| overlay.name.eq_ignore_ascii_case(&stored.name))
            && self.columns[stored_columns.len()..]
                .iter()
                .all(|column| column.hidden())
    }

    pub fn table(
        dialect: &dyn crate::dialect::Dialect,
        tbl_name: Option<&str>,
        module_name: &str,
        args: Vec<Value>,
        syms: &SymbolTable,
    ) -> crate::Result<Arc<VirtualTable>> {
        let module = syms.vtab_modules.get(module_name);
        let (vtab_type, schema) =
            crate::ext::create_virtual_table(module_name, module, args, VTabKind::VirtualTable)?;
        let table_name = tbl_name.unwrap_or(module_name);
        let (columns, strict) = Self::resolve_columns(dialect, table_name, schema)?;
        let vtab = VirtualTable {
            name: table_name.to_owned(),
            columns,
            strict,
            kind: VTabKind::VirtualTable,
            vtab_type,
            vtab_id: VTAB_ID_COUNTER.fetch_add(1, Ordering::Acquire),
            is_droppable: true,
            innocuous: module.is_some_and(|module| module.implementation.innocuous()),
            ident_rules: dialect.ident_rules(),
        };
        Ok(Arc::new(vtab))
    }

    fn resolve_columns(
        dialect: &(impl crate::dialect::Dialect + ?Sized),
        table: &str,
        schema: String,
    ) -> crate::Result<(Vec<Column>, bool)> {
        if let ast::Cmd::Stmt(ast::Stmt::CreateTable {
            body:
                ast::CreateTableBody::ColumnsAndConstraints {
                    columns, options, ..
                },
            ..
        }) = crate::dialect::parse_statement(dialect, &schema)?.ok_or_else(|| {
            LimboError::ParseError("Failed to parse schema from virtual table module".to_string())
        })? {
            Ok((
                Self::columns_from_definitions(table, &columns, dialect.typer(None))?,
                options.contains_strict(),
            ))
        } else {
            Err(LimboError::ParseError(
                "Failed to parse schema from virtual table module".to_string(),
            ))
        }
    }

    /// The columns that `definitions` of the table `table` declare. With a typer, a column with
    /// a SQLite type name that the dialect does not have is an error.
    pub(crate) fn columns_from_definitions(
        table: &str,
        definitions: &[ast::ColumnDefinition],
        typer: Option<&dyn crate::dialect::DialectTyper>,
    ) -> crate::Result<Vec<Column>> {
        // A table keeps its columns for as long as the schema has it. A collect
        // of results does not know the length: the list has room for at least
        // four columns, and doubles its room when it is full.
        let mut columns: Vec<Column> = Vec::new();
        columns.try_reserve_exact(definitions.len())?;
        for definition in definitions {
            // The room is reserved, so the push does not allocate.
            // A virtual table column has a built-in type, so no search path is needed.
            let typing = crate::schema::ColumnTyping {
                typer,
                search_order: &[],
                usage_role: &crate::UsageRole::none(),
            };
            let mut column = if typer.is_some() {
                // HIDDEN marks the column and is not part of the type name, so strip it before
                // the typer sees it.
                let hidden = definition.col_type.as_ref().is_some_and(|col_type| {
                    col_type
                        .name
                        .split(' ')
                        .any(|word| word.eq_ignore_ascii_case("HIDDEN"))
                });
                let mut definition = definition.clone();
                if let Some(col_type) = definition.col_type.as_mut() {
                    col_type.name = col_type
                        .name
                        .split(' ')
                        .filter(|word| !word.eq_ignore_ascii_case("HIDDEN"))
                        .collect::<Vec<_>>()
                        .join(" ");
                }
                let mut column =
                    Column::from_definition(&definition, FromDefinitionFlags::empty(), typing)
                        .map_err(|error| {
                            LimboError::NotSupported(format!(
                                "the dialect cannot type column \"{}\" of virtual table \"{table}\": {error}",
                                definition.col_name.as_str()
                            ))
                        })?;
                column.set_hidden(hidden);
                column
            } else {
                // SQLite reads the affinity from the declared type with HIDDEN in it.
                Column::from_definition(definition, FromDefinitionFlags::empty(), typing)?
            };
            // The module sets each rowid, so no virtual table column is a rowid alias.
            column.set_rowid_alias(false);
            columns.push(column);
        }
        // Like SQLite, HIDDEN marks the column and is not part of its declared type.
        for column in columns.iter_mut().filter(|column| column.hidden()) {
            column.ty_str = column
                .ty_str
                .split(' ')
                .filter(|word| !word.eq_ignore_ascii_case("HIDDEN"))
                .collect::<Vec<_>>()
                .join(" ")
                .into();
        }
        Ok(columns)
    }

    /// Opens a cursor. `times` are the statement's start times, so that `now()` in a
    /// function in FROM matches the rest of the statement.
    pub fn open(
        &self,
        conn: Arc<Connection>,
        times: impl FnOnce() -> crate::dialect::StatementTimes,
    ) -> crate::Result<VirtualTableCursor> {
        match &self.vtab_type {
            VirtualTableType::Pragma(table) => {
                Ok(VirtualTableCursor::new_pragma(table.open(conn)?))
            }
            VirtualTableType::External(table) => Ok(VirtualTableCursor::new_external(
                table.open(conn, self.vtab_id)?,
            )),
            VirtualTableType::Internal(table) => {
                Ok(VirtualTableCursor::new_internal(table.read().open(conn)?))
            }
            VirtualTableType::Function(scan) => Ok(VirtualTableCursor::new_function(
                FunctionScanCursor::new(scan.clone(), conn, times()),
            )),
        }
    }

    pub(crate) fn update(
        &self,
        args: &[Value],
        state: &mut crate::native_ext::ExtensionState,
    ) -> IOResultOr<Option<i64>> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Err(LimboError::ReadOnly.into()),
            VirtualTableType::External(table) => table.update(args, state),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => {
                Err(LimboError::ReadOnly.into())
            }
        }
    }

    pub fn destroy(&self) -> crate::Result<()> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Ok(()),
            VirtualTableType::External(table) => table.destroy(),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => Ok(()),
        }
    }

    pub(crate) fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        match &self.vtab_type {
            VirtualTableType::Pragma(table) => table.best_index(constraints),
            VirtualTableType::External(table) => table.best_index(constraints, order_by),
            VirtualTableType::Internal(table) => table.read().best_index(constraints, order_by),
            VirtualTableType::Function(_) => {
                unreachable!("the planner keeps the arguments of a function in FROM")
            }
        }
    }

    pub(crate) fn begin(&self) -> crate::Result<()> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Err(LimboError::ExtensionError(
                "Pragma virtual tables do not support transactions".to_string(),
            )),
            VirtualTableType::External(table) => table.begin(),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => {
                Err(LimboError::ExtensionError(
                    "Internal virtual tables currently do not support transactions".to_string(),
                ))
            }
        }
    }

    pub(crate) fn commit(&self) -> crate::Result<()> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Err(LimboError::ExtensionError(
                "Pragma virtual tables do not support transactions".to_string(),
            )),
            VirtualTableType::External(table) => table.commit(),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => {
                Err(LimboError::ExtensionError(
                    "Internal virtual tables currently do not support transactions".to_string(),
                ))
            }
        }
    }

    pub(crate) fn rollback(&self) -> crate::Result<()> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Err(LimboError::ExtensionError(
                "Pragma virtual tables do not support transactions".to_string(),
            )),
            VirtualTableType::External(table) => table.rollback(),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => {
                Err(LimboError::ExtensionError(
                    "Internal virtual tables currently do not support transactions".to_string(),
                ))
            }
        }
    }

    pub(crate) fn rename(&self, new_name: &str) -> crate::Result<()> {
        match &self.vtab_type {
            VirtualTableType::Pragma(_) => Err(LimboError::ExtensionError(
                "Pragma virtual tables do not support renaming".to_string(),
            )),
            VirtualTableType::External(table) => table.rename(new_name),
            VirtualTableType::Internal(_) | VirtualTableType::Function(_) => {
                Err(LimboError::ExtensionError(
                    "Internal virtual tables currently do not support renaming".to_string(),
                ))
            }
        }
    }
}

enum VirtualTableCursorInner {
    Pragma(Box<PragmaVirtualTableCursor>),
    External(crate::ext::ExtensionCursor),
    Internal(Arc<RwLock<dyn InternalVirtualTableCursor>>),
    /// A function in FROM. Its code can wait for IO, which an
    /// [InternalVirtualTableCursor] cannot.
    Function(Box<FunctionScanCursor>),
}

pub struct VirtualTableCursor {
    inner: VirtualTableCursorInner,
    null_flag: bool,
    /// The vector that [Self::filter] lends the argument values to an internal
    /// cursor in. The cursor keeps it, so that a filter for each row of an
    /// outer loop does not allocate.
    filter_args: crate::alloc::Vec<Value>,
}

crate::assert::assert_send_sync!(VirtualTableCursor);

impl VirtualTableCursor {
    fn new_pragma(cursor: PragmaVirtualTableCursor) -> Self {
        Self {
            inner: VirtualTableCursorInner::Pragma(Box::new(cursor)),
            null_flag: false,
            filter_args: TursoAllocExt::new(),
        }
    }

    fn new_external(cursor: crate::ext::ExtensionCursor) -> Self {
        Self {
            inner: VirtualTableCursorInner::External(cursor),
            null_flag: false,
            filter_args: TursoAllocExt::new(),
        }
    }

    fn new_internal(cursor: Arc<RwLock<dyn InternalVirtualTableCursor>>) -> Self {
        Self {
            inner: VirtualTableCursorInner::Internal(cursor),
            null_flag: false,
            filter_args: TursoAllocExt::new(),
        }
    }

    fn new_function(cursor: FunctionScanCursor) -> Self {
        Self {
            inner: VirtualTableCursorInner::Function(Box::new(cursor)),
            null_flag: false,
            filter_args: TursoAllocExt::new(),
        }
    }

    pub(crate) fn set_null_flag(&mut self, flag: bool) {
        self.null_flag = flag;
    }

    pub(crate) fn get_null_flag(&self) -> bool {
        self.null_flag
    }

    pub(crate) fn needs_close_at_done(&self) -> bool {
        matches!(&self.inner, VirtualTableCursorInner::External(cursor) if cursor.needs_close_at_done())
    }

    pub(crate) fn next(&mut self) -> IOResultOr<bool> {
        self.null_flag = false;
        let result = match &mut self.inner {
            VirtualTableCursorInner::Pragma(cursor) => return cursor.next().map_err(Into::into),
            VirtualTableCursorInner::External(cursor) => return cursor.next(),
            VirtualTableCursorInner::Internal(cursor) => cursor.write().next(),
            VirtualTableCursorInner::Function(cursor) => return cursor.next(),
        };
        result.map(IOResult::Done).map_err(Into::into)
    }

    pub(crate) fn rowid(&self) -> Option<i64> {
        if self.null_flag {
            return None;
        }
        Some(match &self.inner {
            VirtualTableCursorInner::Pragma(cursor) => cursor.rowid(),
            VirtualTableCursorInner::External(cursor) => cursor.rowid(),
            VirtualTableCursorInner::Internal(cursor) => cursor.read().rowid(),
            VirtualTableCursorInner::Function(cursor) => cursor.rowid(),
        })
    }

    /// Writes the value of `column` into the register `dest`. An internal
    /// cursor writes it into the value of the register, with
    /// [InternalVirtualTableCursor::column_into].
    pub(crate) fn column_into(&mut self, column: usize, dest: &mut Register) -> IOResultOr<()> {
        if let (false, VirtualTableCursorInner::Internal(cursor), Register::Value(value)) =
            (self.null_flag, &self.inner, &mut *dest)
        {
            cursor.read().column_into(column, value)?;
            return Ok(IOResult::Done(()));
        }
        match self.column(column)? {
            IOResult::Done(value) => {
                dest.set_value(value);
                Ok(IOResult::Done(()))
            }
            IOResult::IO(io) => Ok(IOResult::IO(io)),
        }
    }

    pub fn column(&mut self, column: usize) -> IOResultOr<Value> {
        if self.null_flag {
            return Ok(IOResult::Done(Value::Null));
        }
        let result = match &mut self.inner {
            VirtualTableCursorInner::Pragma(cursor) => cursor.column(column),
            VirtualTableCursorInner::External(cursor) => return cursor.column(column),
            VirtualTableCursorInner::Internal(cursor) => cursor.read().column(column),
            VirtualTableCursorInner::Function(cursor) => Ok(cursor.column(column)),
        };
        result.map(IOResult::Done).map_err(Into::into)
    }

    /// Starts a scan with the values of `arg_registers` as the arguments.
    ///
    /// Internal and function cursors read their arguments only during the call, so the
    /// values move out of their registers and back after it, even on error or IO. The
    /// registers must get their values back, because a constant argument,
    /// such as the path of `json_each(doc, '$.a')`, is loaded once for each
    /// statement. Pragma and extension cursors keep their arguments, so they
    /// get copies.
    pub fn filter(
        &mut self,
        idx_num: i32,
        idx_str: Option<String>,
        arg_registers: &mut [Register],
    ) -> IOResultOr<bool> {
        self.filter_with_json_cache(
            idx_num,
            idx_str,
            arg_registers,
            #[cfg(feature = "json")]
            &crate::json::JsonCacheCell::new(),
        )
    }

    /// Like [Self::filter], and an internal cursor can read its document from
    /// `json_cache`, the JSON cache of the statement, with
    /// [InternalVirtualTableCursor::filter_with_json_cache].
    pub(crate) fn filter_with_json_cache(
        &mut self,
        idx_num: i32,
        idx_str: Option<String>,
        arg_registers: &mut [Register],
        #[cfg(feature = "json")] json_cache: &crate::json::JsonCacheCell,
    ) -> IOResultOr<bool> {
        self.null_flag = false;
        match &mut self.inner {
            VirtualTableCursorInner::Pragma(cursor) => cursor
                .filter(copy_values(arg_registers)?)
                .map_err(Into::into),
            VirtualTableCursorInner::External(cursor) => {
                let arg_count = arg_registers.len();
                cursor.filter(idx_num, idx_str, arg_count, copy_values(arg_registers)?)
            }
            inner @ (VirtualTableCursorInner::Internal(_)
            | VirtualTableCursorInner::Function(_)) => {
                let args = &mut self.filter_args;
                args.clear();
                for register in arg_registers.iter_mut() {
                    let value = match register {
                        Register::Value(value) => std::mem::replace(value, Value::Null),
                        register => register.get_value().try_clone()?,
                    };
                    args.try_push(value)?;
                }
                let result = match inner {
                    #[cfg(feature = "json")]
                    VirtualTableCursorInner::Internal(cursor) => cursor
                        .write()
                        .filter_with_json_cache(args, idx_str, idx_num, json_cache)
                        .map(IOResult::Done)
                        .map_err(Into::into),
                    #[cfg(not(feature = "json"))]
                    VirtualTableCursorInner::Internal(cursor) => cursor
                        .write()
                        .filter(args, idx_str, idx_num)
                        .map(IOResult::Done)
                        .map_err(Into::into),
                    VirtualTableCursorInner::Function(cursor) => cursor.filter(args),
                    _ => unreachable!("the arm is of an internal cursor or a function"),
                };
                for (register, value) in arg_registers.iter_mut().zip(args.drain(..)) {
                    if let Register::Value(slot) = register {
                        *slot = value;
                    }
                }
                result
            }
        }
    }

    pub(crate) fn vtab_id(&self) -> Option<u64> {
        match &self.inner {
            VirtualTableCursorInner::Pragma(_) => None,
            VirtualTableCursorInner::External(cursor) => Some(cursor.vtab_id()),
            VirtualTableCursorInner::Internal(_) | VirtualTableCursorInner::Function(_) => None,
        }
    }
}

/// Copies of the values of `registers`.
fn copy_values(registers: &[Register]) -> crate::Result<crate::alloc::Vec<Value>> {
    let mut values = crate::alloc::Vec::try_with_capacity_ext(registers.len())?;
    for register in registers {
        values.try_push(register.get_value().try_clone()?)?;
    }
    Ok(values)
}

#[derive(Debug)]
pub(crate) struct ExtVirtualTable {
    implementation: Arc<VTabModuleImpl>,
    table_ptr: AtomicPtr<c_void>,
}
static VTAB_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

impl Clone for ExtVirtualTable {
    fn clone(&self) -> Self {
        Self {
            implementation: self.implementation.clone(),
            table_ptr: AtomicPtr::new(self.table_ptr.load(Ordering::SeqCst)),
        }
    }
}

impl ExtVirtualTable {
    pub(crate) fn readonly(&self) -> bool {
        self.implementation.readonly
    }
    pub(crate) fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        unsafe {
            IndexInfo::from_ffi((self.implementation.best_idx)(
                constraints.as_ptr(),
                constraints.len() as i32,
                order_by.as_ptr(),
                order_by.len() as i32,
            ))
        }
    }

    /// takes ownership of the provided Args
    pub(crate) fn create(
        implementation: Arc<VTabModuleImpl>,
        args: Vec<Value>,
    ) -> crate::Result<(Self, String)> {
        let args = args.iter().map(Value::to_ffi).collect();
        let (schema, table_ptr) = implementation.create(args)?;
        let vtab = ExtVirtualTable {
            implementation,
            table_ptr: AtomicPtr::new(table_ptr as *mut c_void),
        };
        Ok((vtab, schema))
    }

    /// Accepts a pointer connection that owns the VTable, that the module
    /// can optionally use to query the other tables.
    pub(crate) fn open(
        &self,
        conn: Arc<Connection>,
        id: u64,
    ) -> crate::Result<ExtVirtualTableCursor> {
        // we need a Weak<Connection> to upgrade and call from the extension.
        let weak = Arc::downgrade(&conn);
        let weak_box = Box::into_raw(Box::new(weak));
        let conn = turso_ext::Conn::new(
            weak_box as *mut c_void,
            crate::ext::prepare_stmt,
            crate::ext::execute,
        );
        let ext_conn_ptr = NonNull::new(Box::into_raw(Box::new(conn))).expect("null pointer");
        // store the leaked connection pointer on the table so it can be freed on drop
        let Some(cursor) = NonNull::new(unsafe {
            (self.implementation.open)(
                self.table_ptr.load(Ordering::SeqCst) as *const c_void,
                ext_conn_ptr.as_ptr(),
            ) as *mut c_void
        }) else {
            return Err(LimboError::ExtensionError("Open returned null".to_string()));
        };
        ExtVirtualTableCursor::new(cursor, ext_conn_ptr, self.implementation.clone(), id)
    }

    pub(crate) fn update(&self, args: &[Value]) -> crate::Result<Option<i64>> {
        let arg_count = args.len();
        let ext_args = args.iter().map(|arg| arg.to_ffi()).collect::<Vec<_>>();
        let newrowid = 0i64;
        let rc = unsafe {
            (self.implementation.update)(
                self.table_ptr.load(Ordering::SeqCst) as *const c_void,
                arg_count as i32,
                ext_args.as_ptr(),
                &newrowid as *const _ as *mut i64,
            )
        };
        for arg in ext_args {
            unsafe {
                arg.__free_internal_type();
            }
        }
        match rc {
            ResultCode::OK => Ok(None),
            ResultCode::RowID => Ok(Some(newrowid)),
            _ => Err(LimboError::ExtensionError(rc.to_string())),
        }
    }

    pub(crate) fn destroy(&self) -> crate::Result<()> {
        let rc = unsafe {
            (self.implementation.destroy)(self.table_ptr.load(Ordering::SeqCst) as *const c_void)
        };
        match rc {
            ResultCode::OK => Ok(()),
            _ => Err(LimboError::ExtensionError(rc.to_string())),
        }
    }

    pub(crate) fn commit(&self) -> crate::Result<()> {
        let rc = unsafe { (self.implementation.commit)(self.table_ptr.load(Ordering::SeqCst)) };
        match rc {
            ResultCode::OK => Ok(()),
            _ => Err(LimboError::ExtensionError("Commit failed".to_string())),
        }
    }

    pub(crate) fn begin(&self) -> crate::Result<()> {
        let rc = unsafe { (self.implementation.begin)(self.table_ptr.load(Ordering::SeqCst)) };
        match rc {
            ResultCode::OK => Ok(()),
            _ => Err(LimboError::ExtensionError("Begin failed".to_string())),
        }
    }

    pub(crate) fn rollback(&self) -> crate::Result<()> {
        let rc = unsafe { (self.implementation.rollback)(self.table_ptr.load(Ordering::SeqCst)) };
        match rc {
            ResultCode::OK => Ok(()),
            _ => Err(LimboError::ExtensionError("Rollback failed".to_string())),
        }
    }

    pub(crate) fn rename(&self, new_name: &str) -> crate::Result<()> {
        let c_new_name = std::ffi::CString::new(new_name).unwrap();
        let rc = unsafe {
            (self.implementation.rename)(self.table_ptr.load(Ordering::SeqCst), c_new_name.as_ptr())
        };
        match rc {
            ResultCode::OK => Ok(()),
            _ => Err(LimboError::ExtensionError("Rename failed".to_string())),
        }
    }
}

pub(crate) struct ExtVirtualTableCursor {
    cursor: NonNull<c_void>,
    // the core `[Connection]` pointer the vtab module needs to
    // query other internal tables.
    conn_ptr: Option<NonNull<turso_ext::Conn>>,
    implementation: Arc<VTabModuleImpl>,
    pub(crate) vtab_id: u64,
}

// SAFETY: Extension provider must guarantee Send + Sync on their side
// we cannot properly infer Send + Sync for dynamic libraries
unsafe impl Send for ExtVirtualTableCursor {}
unsafe impl Sync for ExtVirtualTableCursor {}
crate::assert::assert_send_sync!(ExtVirtualTableCursor);

impl ExtVirtualTableCursor {
    fn new(
        cursor: NonNull<c_void>,
        conn_ptr: NonNull<turso_ext::Conn>,
        implementation: Arc<VTabModuleImpl>,
        id: u64,
    ) -> crate::Result<Self> {
        Ok(Self {
            cursor,
            conn_ptr: Some(conn_ptr),
            implementation,
            vtab_id: id,
        })
    }

    pub(crate) fn rowid(&self) -> i64 {
        unsafe { (self.implementation.rowid)(self.cursor.as_ptr()) }
    }

    #[tracing::instrument(skip(self))]
    pub(crate) fn filter(
        &self,
        idx_num: i32,
        idx_str: Option<String>,
        arg_count: usize,
        args: crate::alloc::Vec<Value>,
    ) -> crate::Result<bool> {
        tracing::trace!("xFilter");
        let ext_args = args.iter().map(|arg| arg.to_ffi()).collect::<Vec<_>>();
        let idx_str = match idx_str {
            Some(idx_str) => Some(std::ffi::CString::new(idx_str).map_err(|e| {
                crate::LimboError::InternalError(format!("failed to convert idx_str string: {e}"))
            })?),
            None => None,
        };
        let c_idx_str_ptr = idx_str
            .as_ref()
            .map(|s| s.as_ptr())
            .unwrap_or(std::ptr::null_mut());
        let rc = unsafe {
            (self.implementation.filter)(
                self.cursor.as_ptr(),
                arg_count as i32,
                ext_args.as_ptr(),
                c_idx_str_ptr,
                idx_num,
            )
        };
        for arg in ext_args {
            unsafe {
                arg.__free_internal_type();
            }
        }
        match rc {
            ResultCode::OK => Ok(true),
            ResultCode::EOF => Ok(false),
            _ => Err(LimboError::ExtensionError(rc.to_string())),
        }
    }

    pub(crate) fn column(&self, column: usize) -> crate::Result<Value> {
        let val = unsafe { (self.implementation.column)(self.cursor.as_ptr(), column as u32) };
        Value::from_ffi(val)
    }

    pub(crate) fn next(&self) -> crate::Result<bool> {
        let rc = unsafe { (self.implementation.next)(self.cursor.as_ptr()) };
        match rc {
            ResultCode::OK => Ok(true),
            ResultCode::EOF => Ok(false),
            _ => Err(LimboError::ExtensionError("Next failed".to_string())),
        }
    }
}

impl Drop for ExtVirtualTableCursor {
    fn drop(&mut self) {
        if let Some(ptr) = self.conn_ptr.take() {
            // first free the boxed turso_ext::Conn pointer itself
            let conn = unsafe { Box::from_raw(ptr.as_ptr()) };
            if !conn._ctx.is_null() {
                // we also leaked the Weak 'ctx' pointer, so free this as well
                let _ = unsafe { Box::from_raw(conn._ctx as *mut Weak<Connection>) };
            }
        }
        let result = unsafe { (self.implementation.close)(self.cursor.as_ptr()) };
        if !result.is_ok() {
            tracing::error!("Failed to close virtual table cursor");
        }
    }
}

/// The functions of a FROM item in PostgreSQL, or one call in a select list that returns a set.
/// SQLite's table-valued functions are the other kinds of [VirtualTableType].
///
/// The main loop evaluates the arguments of the calls, in order
/// ([crate::translate::plan::Scan::VirtualTable]), for each row of the tables before it.
/// As in PostgreSQL, several calls, as in `ROWS FROM (f(..), g(..))`, run side by side: a call
/// with no more rows gives NULLs until no call has more rows.
#[derive(Debug)]
pub(crate) struct FunctionScan {
    pub(crate) calls: Vec<FunctionScanCall>,
    /// WITH ORDINALITY: one more column with the row number from 1.
    pub(crate) ordinality: bool,
}

/// A call of a function that the typer chose, in a [FunctionScan].
#[derive(Debug)]
pub(crate) struct FunctionScanCall {
    pub(crate) site: crate::dialect::CallSite,
    pub(crate) code: Arc<dyn crate::dialect::DialectTableFunc>,
    pub(crate) strict: bool,
    /// True when the function returns a set, as generate_series does. Else it returns one row.
    pub(crate) returns_set: bool,
    /// The type of each column of the call.
    pub(crate) columns: Vec<ast::ValueType>,
    /// The column names from the call's column definition list, if it has one.
    pub(crate) definitions: Option<Vec<String>>,
}

struct FunctionScanCursor {
    scan: Arc<FunctionScan>,
    conn: Arc<Connection>,
    /// The start times of the statement that opened the cursor.
    times: crate::dialect::StatementTimes,
    /// The remaining rows of each call, None for a call with no more rows. The locks are never
    /// contended. They only make the cursor Sync.
    rows: Vec<Option<std::sync::Mutex<crate::dialect::TableFuncRows>>>,
    /// The call whose rows wait for IO. After the IO, the next filter call continues the same
    /// scan at that call. A statement reset drops the cursor.
    waiting_call: Option<usize>,
    /// The columns of all calls, without the ordinality column. During an IO wait, only those of
    /// the calls before the one that waits.
    row: Vec<Value>,
    /// The current row number, from 1.
    ordinal: i64,
}

impl FunctionScanCursor {
    fn new(
        scan: Arc<FunctionScan>,
        conn: Arc<Connection>,
        times: crate::dialect::StatementTimes,
    ) -> Self {
        Self {
            scan,
            conn,
            times,
            rows: Vec::new(),
            waiting_call: None,
            row: Vec::new(),
            ordinal: 0,
        }
    }

    /// Starts a scan with `args` and goes to its first row. Returns whether there is one.
    /// After an IO wait, the next call continues the same scan.
    fn filter(&mut self, args: &[Value]) -> IOResultOr<bool> {
        if self.waiting_call.is_some() {
            return self.next();
        }
        self.ordinal = 0;
        self.rows.clear();
        let mut args = args;
        for call in &self.scan.calls {
            let (call_args, rest) = args.split_at(call.site.arguments.len());
            args = rest;
            let rows = if call.strict && call_args.iter().any(|arg| matches!(arg, Value::Null)) {
                // As in PostgreSQL, a strict function is not called with a NULL argument. A set is
                // then empty, and a single row is NULL: `FROM generate_series(1, NULL)` returns no rows.
                (!call.returns_set).then(|| {
                    let nulls = vec![Value::Null; call.columns.len()];
                    Box::new(std::iter::once(Ok(IOResult::Done(nulls))))
                        as crate::dialect::TableFuncRows
                })
            } else {
                let context = crate::dialect::CallContext {
                    site: &call.site,
                    connection: &self.conn,
                    times: self.times,
                };
                Some(call.code.rows(
                    &context,
                    &call.columns,
                    call.definitions.as_deref(),
                    call_args,
                )?)
            };
            self.rows.push(rows.map(std::sync::Mutex::new));
        }
        crate::turso_assert!(args.is_empty(), "the calls take all arguments of the scan");
        self.next()
    }

    /// Goes to the next row. Returns whether there is one.
    fn next(&mut self) -> IOResultOr<bool> {
        let first = match self.waiting_call.take() {
            Some(call) => call,
            None => {
                self.row.clear();
                0
            }
        };
        for index in first..self.rows.len() {
            let width = self.scan.calls[index].columns.len();
            let next = self.rows[index].as_mut().and_then(|rows| {
                rows.get_mut()
                    .expect("the rows of a function in FROM are never shared")
                    .next()
            });
            match next {
                Some(Ok(IOResult::Done(row))) => {
                    crate::turso_assert_eq!(
                        row.len(),
                        width,
                        "a function in FROM gives a value for each of its columns"
                    );
                    self.row.extend(row);
                }
                Some(Ok(IOResult::IO(io))) => {
                    self.waiting_call = Some(index);
                    return Ok(IOResult::IO(io));
                }
                Some(Err(error)) => {
                    self.rows.clear();
                    return Err(error.into());
                }
                None => {
                    self.rows[index] = None;
                    self.row.extend(std::iter::repeat_n(Value::Null, width));
                }
            }
        }
        // A call that gave no row for this row is None now.
        if self.rows.iter().all(Option::is_none) {
            return Ok(IOResult::Done(false));
        }
        self.ordinal += 1;
        Ok(IOResult::Done(true))
    }

    fn rowid(&self) -> i64 {
        self.ordinal
    }

    fn column(&self, column: usize) -> Value {
        match self.row.get(column) {
            Some(value) => value.clone(),
            None => {
                assert!(
                    self.scan.ordinality && column == self.row.len(),
                    "a function in FROM has no column {column}"
                );
                Value::from_i64(self.ordinal)
            }
        }
    }
}

pub trait InternalVirtualTable: std::fmt::Debug + Send + Sync {
    fn name(&self) -> String;
    fn open(
        &self,
        conn: Arc<Connection>,
    ) -> crate::Result<Arc<RwLock<dyn InternalVirtualTableCursor>>>;
    /// best_index is used by the optimizer. See the comment on `Table::best_index`.
    fn best_index(
        &self,
        constraints: &[turso_ext::ConstraintInfo],
        order_by: &[turso_ext::OrderByInfo],
    ) -> Result<turso_ext::IndexInfo, ResultCode>;
    /// The columns of the table, as a `CREATE TABLE` statement would define
    /// them. [`column_definition`] makes one.
    fn columns(&self) -> Vec<ast::ColumnDefinition>;
    /// Whether only a superuser may read the table. True for tables that
    /// show the database file, because they show the rows row-level
    /// security hides. There is no default, so a new table must say.
    fn superuser_only(&self) -> bool;
}

/// The definition of a column named `name` with the declared type
/// `declared_type`, as `CREATE TABLE` would parse `name declared_type`. An
/// empty `declared_type` declares no type. As in SQLite, the word `HIDDEN`
/// in the type hides the column from `SELECT *`.
pub fn column_definition(name: &str, declared_type: &str) -> ast::ColumnDefinition {
    ast::ColumnDefinition {
        col_name: ast::Name::exact(name.to_string()),
        col_type: (!declared_type.is_empty()).then(|| ast::Type {
            namespace: None,
            name: declared_type.to_string(),
            size: None,
            array_dimensions: 0,
        }),
        constraints: Vec::new(),
    }
}

pub trait InternalVirtualTableCursor: Send + Sync {
    /// next returns `Ok(true)` if there are more rows, and `Ok(false)` otherwise.
    fn next(&mut self) -> Result<bool, LimboError>;
    fn rowid(&self) -> i64;
    fn column(&self, column: usize) -> Result<Value, LimboError>;
    /// Writes the value of `column` into `value`, the value that the register
    /// of the column holds. A cursor can write a text value into the buffer of
    /// `value`, so that each row does not allocate a new string. The default
    /// replaces `value` with the value of [Self::column].
    fn column_into(&self, column: usize, value: &mut Value) -> Result<(), LimboError> {
        *value = self.column(column)?;
        Ok(())
    }
    /// Starts a new scan with `args`, and returns `Ok(true)` when the scan has
    /// a first row. VOpen keeps an open cursor when it runs again, as in a
    /// correlated subquery, so a filter must reset all state of the cursor
    /// from an earlier scan, as SQLite's xFilter does.
    fn filter(
        &mut self,
        args: &[Value],
        idx_str: Option<String>,
        idx_num: i32,
    ) -> Result<bool, LimboError>;
    /// Like [Self::filter], for a cursor that can read its document from
    /// `json_cache`, the JSON cache of the statement. The default ignores the
    /// cache.
    #[cfg(feature = "json")]
    fn filter_with_json_cache(
        &mut self,
        args: &[Value],
        idx_str: Option<String>,
        idx_num: i32,
        _json_cache: &crate::json::JsonCacheCell,
    ) -> Result<bool, LimboError> {
        self.filter(args, idx_str, idx_num)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cursor that records the arguments of each filter.
    struct RecordingCursor {
        seen_args: Vec<Vec<Value>>,
    }

    impl InternalVirtualTableCursor for RecordingCursor {
        fn next(&mut self) -> Result<bool, LimboError> {
            Ok(false)
        }

        fn rowid(&self) -> i64 {
            0
        }

        fn column(&self, _column: usize) -> Result<Value, LimboError> {
            Ok(Value::Null)
        }

        fn filter(
            &mut self,
            args: &[Value],
            _idx_str: Option<String>,
            _idx_num: i32,
        ) -> Result<bool, LimboError> {
            self.seen_args.push(args.to_vec());
            Ok(false)
        }
    }

    #[test]
    fn filter_lends_argument_values_and_gives_them_back() {
        let recording = Arc::new(RwLock::new(RecordingCursor {
            seen_args: Vec::new(),
        }));
        let mut cursor = VirtualTableCursor::new_internal(recording.clone());
        for round in 0..2 {
            let mut registers = [
                Register::Value(Value::build_text(format!("{{\"round\":{round}}}"))),
                Register::Value(Value::build_text("$.round")),
            ];
            assert!(matches!(
                cursor.filter(0, None, &mut registers).unwrap(),
                IOResult::Done(false)
            ));
            assert_eq!(
                registers[0].get_value(),
                &Value::build_text(format!("{{\"round\":{round}}}"))
            );
            assert_eq!(registers[1].get_value(), &Value::build_text("$.round"));
        }
        let seen_args = &recording.read().seen_args;
        assert_eq!(seen_args.len(), 2);
        for (round, args) in seen_args.iter().enumerate() {
            assert_eq!(
                args,
                &vec![
                    Value::build_text(format!("{{\"round\":{round}}}")),
                    Value::build_text("$.round"),
                ]
            );
        }
    }

    /// A function in FROM that waits for IO before each row. A row is the argument and
    /// the row number.
    #[derive(Debug)]
    struct WaitingCode {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl crate::dialect::DialectTableFunc for WaitingCode {
        fn rows(
            &self,
            _context: &crate::dialect::CallContext<'_>,
            _columns: &[ast::ValueType],
            _definitions: Option<&[String]>,
            args: &[Value],
        ) -> crate::Result<crate::dialect::TableFuncRows> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let argument = args[0].clone();
            Ok(Box::new((0..4).map(move |item| {
                Ok(if item % 2 == 0 {
                    IOResult::IO(crate::types::IOCompletions(
                        crate::io::Completion::new_yield(),
                    ))
                } else {
                    IOResult::Done(vec![argument.clone(), Value::from_i64(item / 2)])
                })
            })))
        }
    }

    #[test]
    fn function_scan_goes_on_with_its_rows_after_a_wait_for_io() {
        let (code, mut cursor) = waiting_scan(1);
        let calls = || code.calls.load(std::sync::atomic::Ordering::SeqCst);
        for round in 1..=2 {
            let argument = Value::from_i64(10 * round);
            let mut registers = [Register::Value(argument.clone())];
            // The rows wait before the first row. The registers get their values back, so
            // the instruction can run again.
            assert!(matches!(
                cursor.filter(0, None, &mut registers).unwrap(),
                IOResult::IO(_)
            ));
            assert_eq!(registers[0].get_value(), &argument);
            // Running the filter again continues the same call.
            assert!(matches!(
                cursor.filter(0, None, &mut registers).unwrap(),
                IOResult::Done(true)
            ));
            assert_eq!(calls(), round as usize);
            assert_eq!(
                row::<2>(&mut cursor),
                [argument.clone(), Value::from_i64(0)]
            );
            assert_eq!(cursor.rowid(), Some(1));
            assert!(matches!(cursor.next().unwrap(), IOResult::IO(_)));
            assert!(matches!(cursor.next().unwrap(), IOResult::Done(true)));
            assert_eq!(row::<2>(&mut cursor), [argument, Value::from_i64(1)]);
            assert_eq!(cursor.rowid(), Some(2));
            assert!(matches!(cursor.next().unwrap(), IOResult::Done(false)));
            assert_eq!(calls(), round as usize);
        }
    }

    #[test]
    fn function_scan_with_two_calls_goes_on_at_the_call_that_waits_for_io() {
        let (code, mut cursor) = waiting_scan(2);
        let mut registers = [
            Register::Value(Value::from_i64(10)),
            Register::Value(Value::from_i64(20)),
        ];
        // Each call waits before each of its rows. The first call gives its row before the
        // second call waits, and the scan goes on at the second call.
        for _ in 0..2 {
            assert!(matches!(
                cursor.filter(0, None, &mut registers).unwrap(),
                IOResult::IO(_)
            ));
        }
        assert!(matches!(
            cursor.filter(0, None, &mut registers).unwrap(),
            IOResult::Done(true)
        ));
        assert_eq!(code.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        let value = Value::from_i64;
        assert_eq!(
            row::<4>(&mut cursor),
            [value(10), value(0), value(20), value(0)]
        );
        for _ in 0..2 {
            assert!(matches!(cursor.next().unwrap(), IOResult::IO(_)));
        }
        assert!(matches!(cursor.next().unwrap(), IOResult::Done(true)));
        assert_eq!(
            row::<4>(&mut cursor),
            [value(10), value(1), value(20), value(1)]
        );
        assert_eq!(cursor.rowid(), Some(2));
        assert!(matches!(cursor.next().unwrap(), IOResult::Done(false)));
    }

    /// The first `N` columns of the current row of a function in FROM.
    fn row<const N: usize>(cursor: &mut VirtualTableCursor) -> [Value; N] {
        std::array::from_fn(|column| match cursor.column(column).unwrap() {
            IOResult::Done(value) => value,
            IOResult::IO(_) => panic!("a column of a function in FROM does not wait"),
        })
    }

    /// A cursor of a function in FROM with `calls` calls of one [WaitingCode], which is also
    /// returned.
    fn waiting_scan(calls: usize) -> (Arc<WaitingCode>, VirtualTableCursor) {
        let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
        let db = crate::Database::open_file(
            io,
            ":memory:",
            Arc::new(crate::dialect::cannot_parse::DialectThatCannotParse),
        )
        .unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new(
                crate::security::roles::SessionRole::Superuser,
            ))
            .unwrap();
        let column = ast::ValueType {
            ty: ast::DialectType::plain(ast::TypeId(1)),
            collation: ast::CollationId::NONE,
        };
        let code = Arc::new(WaitingCode {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let call = || FunctionScanCall {
            site: crate::dialect::CallSite {
                function: Some(ast::FunctionId(1)),
                arguments: vec![column],
                result: column,
                input_collation: ast::CollationId::NONE,
            },
            code: code.clone(),
            strict: true,
            returns_set: true,
            columns: vec![column, column],
            definitions: None,
        };
        let scan = FunctionScan {
            calls: std::iter::repeat_with(call).take(calls).collect(),
            ordinality: false,
        };
        let now = crate::WallClockInstant { secs: 0, micros: 0 };
        let times = crate::dialect::StatementTimes {
            statement: now,
            transaction: now,
        };
        let cursor =
            VirtualTableCursor::new_function(FunctionScanCursor::new(Arc::new(scan), conn, times));
        (code, cursor)
    }
}
