#[cfg(feature = "fs")]
mod dynamic;
mod function;
mod vtab;
mod vtab_xconnect;
use crate::index_method::backing_btree::BackingBtreeIndexMethod;
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
use crate::index_method::fts::{FtsIndexMethod, FTS_INDEX_METHOD_NAME};
use crate::index_method::toy_vector_sparse_ivf::VectorSparseInvertedIndexMethod;
use crate::index_method::{
    BACKING_BTREE_INDEX_METHOD_NAME, TOY_VECTOR_SPARSE_IVF_INDEX_METHOD_NAME,
};
use crate::namespace::NamespaceId;
use crate::schema::{Schema, Table};
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::Mutex;
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
use crate::UringIO;
#[cfg(all(target_os = "windows", feature = "experimental_win_iocp", not(miri)))]
use crate::WindowsIOCP;
pub(crate) use vtab::{
    create_virtual_table, ExtensionCursor, ExtensionTable, ModuleImplementation,
};

use crate::{
    function::{ExternalFunc, ReturnType},
    Connection, Database,
};
use crate::{vtab::VirtualTable, SymbolTable};
#[cfg(feature = "fs")]
use crate::{LimboError, IO};
#[cfg(feature = "fs")]
pub use dynamic::{add_builtin_vfs_extensions, add_vfs_module, list_vfs_modules, VfsMod};
use std::{
    ffi::{c_char, c_void, CStr, CString},
    sync::Arc,
};
use turso_ext::{
    ContextDestructor, ExtensionApi, InitAggFunction, ResultCode, ScalarFunction, VTabKind,
    VTabModuleImpl, ValueDestructor,
};
pub use turso_ext::{FinalizeFunction, StepFunction, Value as ExtValue, ValueType as ExtValueType};
pub use vtab_xconnect::{execute, prepare_stmt};

/// The context passed to extensions to register with Core
/// along with the function pointers
#[repr(C)]
pub struct ExtensionCtx {
    syms: *mut SymbolTable,
    schema: *mut c_void,
    /// We must bump the prepare context generation so prepared statements
    /// know they need to be reprepared after extension registration.
    prepare_context_generation: *const AtomicU64,
    /// The dialect of the database, which parses the schema that a
    /// table-valued function module declares.
    dialect: Arc<dyn crate::dialect::Dialect>,
}

pub(crate) unsafe extern "C" fn register_vtab_module(
    ctx: *mut c_void,
    name: *const c_char,
    module: VTabModuleImpl,
    kind: VTabKind,
) -> ResultCode {
    if name.is_null() || ctx.is_null() {
        return ResultCode::Error;
    }

    let c_str = unsafe { CString::from_raw(name as *mut c_char) };
    let name_str = match c_str.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return ResultCode::Error,
    };

    let ext_ctx = unsafe { &mut *(ctx as *mut ExtensionCtx) };
    let module = Arc::new(module);
    let vmodule = VTabImpl {
        module_kind: kind,
        implementation: ModuleImplementation::C(module),
    };

    unsafe {
        let syms = &mut *ext_ctx.syms;
        Arc::make_mut(&mut syms.vtab_modules).insert(name_str.clone(), vmodule.into());
        if !ext_ctx.prepare_context_generation.is_null() {
            (*ext_ctx.prepare_context_generation).fetch_add(1, Ordering::Release);
        }

        // A context without a schema registers the module only. The shared
        // built-in extensions are registered this way, see
        // `Database::add_builtin_function_tables`.
        if kind == VTabKind::TableValuedFunction && !ext_ctx.schema.is_null() {
            if let Ok(vtab) = VirtualTable::function(ext_ctx.dialect.as_ref(), &name_str, syms) {
                let table = Arc::new(Table::Virtual(vtab));
                let mutex = &*(ext_ctx.schema as *mut Mutex<Arc<Schema>>);
                let mut guard = mutex.lock();
                let Ok(schema) = Schema::try_make_mut(&mut guard) else {
                    return ResultCode::Error;
                };
                schema.insert_table(NamespaceId::ROOT, name_str, table);
            } else {
                return ResultCode::Error;
            }
        }
    }
    ResultCode::OK
}

#[derive(Clone)]
pub struct VTabImpl {
    pub module_kind: VTabKind,
    pub implementation: ModuleImplementation,
}

/// Registers a function that core implements through the extension API.
/// Unlike a loaded extension's function, it states the type it returns, so
/// expressions that call it have a known type. `None` means the type depends
/// on the arguments: `time_get(t, 'second')` is a REAL, other fields INTEGERs.
pub(crate) unsafe fn register_scalar_function(
    ctx: *mut c_void,
    name: *const c_char,
    func: ScalarFunction,
    return_type: Option<ReturnType>,
) -> ResultCode {
    unsafe { add_scalar_function(ctx, name, -1, false, 0, func, None, None, return_type) }
}

pub(crate) unsafe extern "C" fn register_scalar_function_with_options(
    ctx: *mut c_void,
    name: *const c_char,
    argc: i32,
    deterministic: bool,
    context: usize,
    callback: ScalarFunction,
    context_destructor: Option<ContextDestructor>,
    value_destructor: Option<ValueDestructor>,
) -> ResultCode {
    unsafe {
        add_scalar_function(
            ctx,
            name,
            argc,
            deterministic,
            context,
            callback,
            context_destructor,
            value_destructor,
            None,
        )
    }
}

#[expect(clippy::too_many_arguments)]
unsafe fn add_scalar_function(
    ctx: *mut c_void,
    name: *const c_char,
    argc: i32,
    deterministic: bool,
    context: usize,
    callback: ScalarFunction,
    context_destructor: Option<ContextDestructor>,
    value_destructor: Option<ValueDestructor>,
    return_type: Option<ReturnType>,
) -> ResultCode {
    if ctx.is_null() || name.is_null() {
        return ResultCode::InvalidArgs;
    }
    let c_str = unsafe { CStr::from_ptr(name) };
    let name_str = match c_str.to_str() {
        Ok(s) => crate::util::fold_ascii_case(s),
        Err(_) => return ResultCode::InvalidArgs,
    };
    let function = match ExternalFunc::new_scalar(
        name_str.clone(),
        argc,
        deterministic,
        context,
        callback,
        context_destructor,
        value_destructor,
        return_type,
    ) {
        Ok(function) => function,
        Err(_) => return ResultCode::InvalidArgs,
    };
    let ext_ctx = unsafe { &mut *(ctx as *mut ExtensionCtx) };
    unsafe {
        Arc::make_mut(&mut (*ext_ctx.syms).functions).insert(name_str, Arc::new(function));
        if !ext_ctx.prepare_context_generation.is_null() {
            (*ext_ctx.prepare_context_generation).fetch_add(1, Ordering::Release);
        }
    }
    ResultCode::OK
}

pub(crate) unsafe extern "C" fn unregister_function(
    ctx: *mut c_void,
    name: *const c_char,
) -> ResultCode {
    if ctx.is_null() || name.is_null() {
        return ResultCode::InvalidArgs;
    }
    let c_str = unsafe { CStr::from_ptr(name) };
    let name_str = match c_str.to_str() {
        Ok(s) => crate::util::fold_ascii_case(s),
        Err(_) => return ResultCode::InvalidArgs,
    };
    let ext_ctx = unsafe { &mut *(ctx as *mut ExtensionCtx) };
    unsafe {
        if Arc::make_mut(&mut (*ext_ctx.syms).functions)
            .remove(&name_str)
            .is_none()
        {
            return ResultCode::NotFound;
        }
        if !ext_ctx.prepare_context_generation.is_null() {
            (*ext_ctx.prepare_context_generation).fetch_add(1, Ordering::Release);
        }
    }
    ResultCode::OK
}

pub(crate) unsafe extern "C" fn register_aggregate_function(
    ctx: *mut c_void,
    name: *const c_char,
    args: i32,
    context: usize,
    init_func: InitAggFunction,
    step_func: StepFunction,
    finalize_func: FinalizeFunction,
    context_destructor: Option<ContextDestructor>,
    aggregate_destructor: Option<ContextDestructor>,
    value_destructor: Option<ValueDestructor>,
) -> ResultCode {
    if ctx.is_null() || name.is_null() {
        return ResultCode::InvalidArgs;
    }
    let c_str = unsafe { CStr::from_ptr(name) };
    let name_str = match c_str.to_str() {
        Ok(s) => crate::util::fold_ascii_case(s),
        Err(_) => return ResultCode::InvalidArgs,
    };
    let function = match ExternalFunc::new_aggregate(
        name_str.clone(),
        args,
        context,
        (init_func, step_func, finalize_func),
        context_destructor,
        aggregate_destructor,
        value_destructor,
    ) {
        Ok(function) => function,
        Err(_) => return ResultCode::InvalidArgs,
    };
    let ext_ctx = unsafe { &mut *(ctx as *mut ExtensionCtx) };
    unsafe {
        Arc::make_mut(&mut (*ext_ctx.syms).functions).insert(name_str, Arc::new(function));
        if !ext_ctx.prepare_context_generation.is_null() {
            (*ext_ctx.prepare_context_generation).fetch_add(1, Ordering::Release);
        }
    }
    ResultCode::OK
}

impl Database {
    #[cfg(feature = "fs")]
    #[allow(clippy::arc_with_non_send_sync, dead_code)]
    pub fn open_with_vfs(
        &self,
        path: &str,
        vfs: &str,
        dialect: Arc<dyn crate::Dialect>,
    ) -> crate::Result<(Arc<dyn IO>, Arc<Database>)> {
        use crate::{MemoryIO, SyscallIO};
        use dynamic::get_vfs_modules;

        let io: Arc<dyn IO> = match vfs {
            "memory" => Arc::new(MemoryIO::new()),
            #[cfg(feature = "io_memory_yield")]
            "memory_yield" => Arc::new(crate::MemoryYieldIO::new()),
            "syscall" => Arc::new(SyscallIO::new()?),
            #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
            "io_uring" => Arc::new(UringIO::new()?),
            #[cfg(all(target_os = "windows", feature = "experimental_win_iocp", not(miri)))]
            "experimental_win_iocp" => Arc::new(WindowsIOCP::new()?),
            other => match get_vfs_modules().iter().find(|v| v.0 == vfs) {
                Some((_, vfs)) => vfs.clone(),
                None => {
                    return Err(LimboError::InvalidArgument(format!("no such VFS: {other}")));
                }
            },
        };
        let db = Self::open_file(io.clone(), path, dialect)?;
        Ok((io, db))
    }

    /// Register any built-in extensions that can be stored on the Database so we do not have
    /// to register these once-per-connection, and the connection can just extend its symbol table
    pub fn register_global_builtin_extensions(&self) -> Result<(), String> {
        let syms = self.builtin_syms.data_ptr();
        // Pass the mutex pointer and the appropriate handler
        let schema_mutex_ptr =
            &*self.schema as *const Mutex<Arc<Schema>> as *mut Mutex<Arc<Schema>>;
        let ctx = Box::into_raw(Box::new(ExtensionCtx {
            syms,
            schema: schema_mutex_ptr as *mut c_void,
            prepare_context_generation: std::ptr::null(),
            dialect: self.dialect(),
        }));
        #[allow(unused)]
        let mut ext_api = ExtensionApi {
            ctx: ctx as *mut c_void,
            register_scalar_function: register_scalar_function_with_options,
            register_aggregate_function,
            unregister_function,
            register_vtab_module,
            #[cfg(feature = "fs")]
            vfs_interface: turso_ext::VfsInterface {
                register_vfs: dynamic::register_vfs,
                builtin_vfs: std::ptr::null_mut(),
                builtin_vfs_count: 0,
            },
        };

        // The built-in index methods, and the functions and modules that these
        // extensions register, are the same for every database. Thus they are
        // registered one time for each process, in a symbol table of their
        // own, and the databases share its maps. A database that changes a map
        // gets its own copy.
        static BUILTINS: std::sync::OnceLock<SymbolTable> = std::sync::OnceLock::new();
        let builtins = BUILTINS.get_or_init(|| {
            let mut builtins = SymbolTable::new();
            let index_methods = Arc::make_mut(&mut builtins.index_methods);
            index_methods.insert(
                TOY_VECTOR_SPARSE_IVF_INDEX_METHOD_NAME.to_string(),
                Arc::new(VectorSparseInvertedIndexMethod),
            );
            index_methods.insert(
                BACKING_BTREE_INDEX_METHOD_NAME.to_string(),
                Arc::new(BackingBtreeIndexMethod),
            );
            #[cfg(all(feature = "fts", not(target_family = "wasm")))]
            index_methods.insert(FTS_INDEX_METHOD_NAME.to_string(), Arc::new(FtsIndexMethod));
            // The registration writes to the symbol table of the context. The
            // shared table belongs to no database, so the context has no
            // schema while it registers: a table-valued function module gets
            // no table here, and each database gets the table of the module
            // from add_builtin_function_tables.
            unsafe {
                (*ctx).syms = &mut builtins;
                (*ctx).schema = std::ptr::null_mut();
            }
            #[cfg(feature = "uuid")]
            crate::uuid::register_extension(&mut ext_api);
            #[cfg(feature = "time")]
            crate::time::register_extension(&mut ext_api);
            #[cfg(feature = "percentile")]
            crate::percentile::register_extension(&mut ext_api);
            crate::regexp::register_extension(&mut ext_api);
            #[cfg(feature = "series")]
            crate::series::register_extension(&mut ext_api);
            unsafe {
                (*ctx).syms = syms;
                (*ctx).schema = schema_mutex_ptr as *mut c_void;
            }
            builtins
        });
        self.builtin_syms.write().extend(builtins);
        self.add_builtin_function_tables(builtins);
        #[cfg(feature = "fs")]
        {
            let vfslist = add_builtin_vfs_extensions(Some(ext_api)).map_err(|e| e.to_string())?;
            for (name, vfs) in vfslist {
                add_vfs_module(name, vfs);
            }
        }
        let _ = unsafe { Box::from_raw(ctx) };
        Ok(())
    }

    /// Puts the table of each table-valued function module of `builtins`, the
    /// shared built-in symbol table, in the schema of the database. The table
    /// holds no state of a database, so the databases of one dialect share it.
    /// The dialect parses the schema that the module declares, so each dialect
    /// has its own table. A module whose schema the dialect cannot parse gets
    /// no table.
    fn add_builtin_function_tables(&self, builtins: &SymbolTable) {
        // The tables, with the name of their dialect and of their module. A
        // process uses few dialects, and the series extension registers one
        // module.
        type Tables = Vec<(&'static str, String, Arc<Table>)>;
        static TABLES: std::sync::Mutex<Tables> = std::sync::Mutex::new(Vec::new());
        let dialect = self.dialect();
        let modules = builtins
            .vtab_modules
            .iter()
            .filter(|(_, module)| module.module_kind == VTabKind::TableValuedFunction);
        for (name, _) in modules {
            let table = {
                let mut tables = TABLES.lock().unwrap_or_else(|e| e.into_inner());
                let shared = tables
                    .iter()
                    .find(|(dialect_name, module_name, _)| {
                        *dialect_name == dialect.name() && module_name == name
                    })
                    .map(|(_, _, table)| Arc::clone(table));
                match shared {
                    Some(table) => table,
                    None => {
                        let Ok(vtab) = VirtualTable::function(dialect.as_ref(), name, builtins)
                        else {
                            continue;
                        };
                        let table = Arc::new(Table::Virtual(vtab));
                        tables.push((dialect.name(), name.clone(), Arc::clone(&table)));
                        table
                    }
                }
            };
            let mut guard = self.schema.lock();
            if let Ok(schema) = Schema::try_make_mut(&mut guard) {
                schema.insert_table(NamespaceId::ROOT, name.as_str(), table);
            }
        }
    }
}

impl Connection {
    /// Register statically linked functions or virtual tables against this
    /// connection using the generic extension API.
    pub fn register_static_extension<F>(&self, register: F)
    where
        F: FnOnce(&mut ExtensionApi),
    {
        unsafe {
            let mut ext_api = self._build_turso_ext();
            register(&mut ext_api);
            self._free_extension_ctx(ext_api);
        }
    }

    /// Build the connection's extension api context for manually registering an extension.
    /// you probably want to use `Connection::load_extension(path)`.
    ///
    /// # Safety
    /// Only to be used when registering a staticly linked extension manually.
    /// You should only ever call this method on your applications startup,
    /// The caller is responsible for calling `_free_extension_ctx` after registering the
    /// extension.
    ///
    /// usage:
    /// ```ignore
    /// let ext_api = conn._build_turso_ext();
    /// unsafe {
    ///     my_extension::register_extension(&mut ext_api);
    ///     conn._free_extension_ctx(ext_api);
    /// }
    ///```
    pub unsafe fn _build_turso_ext(&self) -> ExtensionApi {
        let schema_mutex_ptr =
            &*self.db.schema as *const Mutex<Arc<Schema>> as *mut Mutex<Arc<Schema>>;
        let ctx = ExtensionCtx {
            syms: self.syms.data_ptr(),
            schema: schema_mutex_ptr as *mut c_void,
            prepare_context_generation: &self.prepare_context_generation as *const _,
            dialect: self.dialect(),
        };
        let ctx = Box::into_raw(Box::new(ctx)) as *mut c_void;
        ExtensionApi {
            ctx,
            register_scalar_function: register_scalar_function_with_options,
            register_aggregate_function,
            unregister_function,
            register_vtab_module,
            #[cfg(feature = "fs")]
            vfs_interface: turso_ext::VfsInterface {
                register_vfs: dynamic::register_vfs,
                builtin_vfs: std::ptr::null_mut(),
                builtin_vfs_count: 0,
            },
        }
    }

    /// Free the connection's extension libary context after registering an extension manually.
    /// # Safety
    /// Only to be used if you have previously called Connection::build_turso_ext
    pub unsafe fn _free_extension_ctx(&self, api: ExtensionApi) {
        if api.ctx.is_null() {
            return;
        }
        let _ = unsafe { Box::from_raw(api.ctx as *mut ExtensionCtx) };
    }
}
