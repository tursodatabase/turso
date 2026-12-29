use crate::native_ext::{ExtensionState, ModuleFactory, NativeCursor, NativeTable};
use crate::sync::{Arc, Mutex};
use crate::types::IOResultOr;
use crate::vtab::{ExtVirtualTable, ExtVirtualTableCursor, VirtualTableType};
use crate::{Connection, IOResult, LimboError, Result, Value};
use turso_ext::{ConstraintInfo, IndexInfo, OrderByInfo, ResultCode, VTabKind, VTabModuleImpl};

#[derive(Clone, Debug)]
pub enum ModuleImplementation {
    C(Arc<VTabModuleImpl>),
    Native(Arc<dyn ModuleFactory>),
}

impl ModuleImplementation {
    pub fn create_schema(&self, args: Vec<Value>) -> Result<String> {
        match self {
            Self::C(module) => Ok(module.create_schema(args.iter().map(Value::to_ffi).collect())?),
            Self::Native(module) => module.schema(&args),
        }
    }

    fn create(&self, module_name: &str, args: Vec<Value>) -> Result<(VirtualTableType, String)> {
        let (instance, schema) = self.create_instance(&args)?;
        let table = ExtensionTable {
            module: self.clone(),
            module_name: module_name.into(),
            args: args.into(),
            schema: schema.as_str().into(),
            instance: Arc::new(Mutex::new(Some(instance))),
        };
        Ok((VirtualTableType::External(table), schema))
    }

    fn create_instance(&self, args: &[Value]) -> Result<(ExtensionTableInstance, String)> {
        match self {
            Self::C(module) => {
                let (table, schema) = ExtVirtualTable::create(module.clone(), args)?;
                Ok((ExtensionTableInstance::C(table), schema))
            }
            Self::Native(module) => {
                let schema = module.schema(args)?;
                Ok((ExtensionTableInstance::Native(module.create(args)?), schema))
            }
        }
    }

    pub(crate) fn innocuous(&self) -> bool {
        match self {
            Self::C(_) => false,
            Self::Native(module) => module.innocuous(),
        }
    }
}

pub(crate) fn create_virtual_table(
    module_name: &str,
    module: Option<&Arc<super::VTabImpl>>,
    args: Vec<Value>,
    kind: VTabKind,
) -> Result<(VirtualTableType, String)> {
    let module = module.ok_or_else(|| {
        LimboError::ExtensionError(format!("Virtual table module not found: {module_name}"))
    })?;
    if kind != module.module_kind {
        let expected = match kind {
            VTabKind::VirtualTable => "virtual table",
            VTabKind::TableValuedFunction => "table-valued function",
        };
        return Err(LimboError::ExtensionError(format!(
            "{module_name} is not a {expected} module"
        )));
    }
    module.implementation.create(module_name, args)
}

/// A virtual table of an extension module.
///
/// DROP TABLE destroys the table of the module at once, but a ROLLBACK puts
/// this entry back into the schema. As in SQLite, the next use of the entry
/// then connects it to its module again.
#[derive(Clone, Debug)]
pub(crate) struct ExtensionTable {
    module: ModuleImplementation,
    module_name: Arc<str>,
    args: Arc<[Value]>,
    /// The CREATE TABLE statement that the module declared for the columns.
    schema: Arc<str>,
    /// None after destroy, until the next use. Clones share it, because a
    /// rename puts a clone of the table in the schema and a ROLLBACK can put
    /// the original back.
    instance: Arc<Mutex<Option<ExtensionTableInstance>>>,
}

impl ExtensionTable {
    /// Whether `USING module_name(args)` makes this table.
    pub(crate) fn is_made_by(&self, module_name: &str, args: &[Value]) -> bool {
        *self.module_name == *module_name && *self.args == *args
    }

    pub(crate) fn readonly(&self) -> bool {
        // If the module cannot connect, the write reports its error.
        match self.connect() {
            Ok(ExtensionTableInstance::C(table)) => table.readonly(),
            Ok(ExtensionTableInstance::Native(table)) => table.readonly(),
            Err(_) => false,
        }
    }

    pub(crate) fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        match self.connect().map_err(|_| ResultCode::Error)? {
            ExtensionTableInstance::C(table) => table.best_index(constraints, order_by),
            ExtensionTableInstance::Native(table) => table.best_index(constraints, order_by),
        }
    }

    pub(crate) fn open(&self, connection: Arc<Connection>, id: u64) -> Result<ExtensionCursor> {
        match self.connect()? {
            ExtensionTableInstance::C(table) => Ok(ExtensionCursor::C(table.open(connection, id)?)),
            ExtensionTableInstance::Native(table) => {
                Ok(ExtensionCursor::Native(table.open(connection, id)?))
            }
        }
    }

    pub(crate) fn update(
        &self,
        args: &[Value],
        state: &mut ExtensionState,
    ) -> IOResultOr<Option<i64>> {
        match self.connect()? {
            ExtensionTableInstance::C(table) => {
                table.update(args).map(IOResult::Done).map_err(Into::into)
            }
            ExtensionTableInstance::Native(table) => table.update(state, args),
        }
    }

    pub(crate) fn begin(&self) -> Result<()> {
        match self.connect()? {
            ExtensionTableInstance::C(table) => table.begin(),
            ExtensionTableInstance::Native(table) => table.begin(),
        }
    }

    pub(crate) fn commit(&self) -> Result<()> {
        // A destroyed table has no transaction to end.
        let instance = self.instance.lock().clone();
        match instance {
            Some(ExtensionTableInstance::C(table)) => table.commit(),
            Some(ExtensionTableInstance::Native(table)) => table.commit(),
            None => Ok(()),
        }
    }

    pub(crate) fn rollback(&self) -> Result<()> {
        // A destroyed table has no transaction to end.
        let instance = self.instance.lock().clone();
        match instance {
            Some(ExtensionTableInstance::C(table)) => table.rollback(),
            Some(ExtensionTableInstance::Native(table)) => table.rollback(),
            None => Ok(()),
        }
    }

    pub(crate) fn rename(&self, name: &str) -> Result<()> {
        match self.connect()? {
            ExtensionTableInstance::C(table) => table.rename(name),
            ExtensionTableInstance::Native(table) => table.rename(name),
        }
    }

    /// The table of the module. Creates it again if it was destroyed.
    fn connect(&self) -> Result<ExtensionTableInstance> {
        let mut slot = self.instance.lock();
        if let Some(instance) = &*slot {
            return Ok(instance.clone());
        }
        let (instance, schema) = self.module.create_instance(&self.args)?;
        if *schema != *self.schema {
            // The entry in the schema has the columns of the first declaration.
            instance.destroy()?;
            return Err(LimboError::ExtensionError(
                "the module declared different columns for the virtual table".to_string(),
            ));
        }
        Ok(slot.insert(instance).clone())
    }

    /// Does nothing if the table of the module is already destroyed.
    pub(crate) fn destroy(&self) -> Result<()> {
        // A C module frees its table also when destroy fails, so the table is
        // taken out before the call.
        let instance = self.instance.lock().take();
        instance.map_or(Ok(()), |instance| instance.destroy())
    }
}

#[derive(Clone, Debug)]
enum ExtensionTableInstance {
    C(ExtVirtualTable),
    Native(NativeTable),
}

impl ExtensionTableInstance {
    fn destroy(&self) -> Result<()> {
        match self {
            Self::C(table) => table.destroy(),
            Self::Native(table) => table.destroy(),
        }
    }
}

pub(crate) enum ExtensionCursor {
    C(ExtVirtualTableCursor),
    Native(NativeCursor),
}

impl ExtensionCursor {
    pub(crate) fn needs_close_at_done(&self) -> bool {
        matches!(self, Self::Native(_))
    }

    pub(crate) fn next(&mut self) -> IOResultOr<bool> {
        match self {
            Self::C(cursor) => cursor.next().map(IOResult::Done).map_err(Into::into),
            Self::Native(cursor) => cursor.cursor.next(),
        }
    }

    pub(crate) fn rowid(&self) -> i64 {
        match self {
            Self::C(cursor) => cursor.rowid(),
            Self::Native(cursor) => cursor.cursor.rowid(),
        }
    }

    pub(crate) fn column(&mut self, column: usize) -> IOResultOr<Value> {
        match self {
            Self::C(cursor) => cursor
                .column(column)
                .map(IOResult::Done)
                .map_err(Into::into),
            Self::Native(cursor) => cursor.cursor.column(column),
        }
    }

    pub(crate) fn filter(
        &mut self,
        idx_num: i32,
        idx_str: Option<String>,
        arg_count: usize,
        args: crate::alloc::Vec<Value>,
    ) -> IOResultOr<bool> {
        match self {
            Self::C(cursor) => cursor
                .filter(idx_num, idx_str, arg_count, args)
                .map(IOResult::Done)
                .map_err(Into::into),
            Self::Native(cursor) => cursor.cursor.filter(&args, idx_str.as_deref(), idx_num),
        }
    }

    pub(crate) fn vtab_id(&self) -> u64 {
        match self {
            Self::C(cursor) => cursor.vtab_id,
            Self::Native(cursor) => cursor.vtab_id,
        }
    }
}
