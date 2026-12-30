//! How a dialect stores the objects of a database: the [`Catalog`] that DDL
//! translation writes through, and what the dialect's bytecode tells the
//! in-memory schema once the command is stored.

use crate::ast::{self, Grantee, Privilege, RoleSpec};
use crate::dialect::{ConstraintIndexName, Dialect, SchemaStateRow, TableChange};
use crate::schema::{StoredBindFailure, UnbuiltViewsAndIndexes};
use crate::{
    namespace::{NamespaceId, NamespaceRef},
    schema::{load::LoadStep, BTreeTable, Index, Schema, UniqueSet},
    translate::{
        emitter::Resolver,
        schema::{
            alloc_sqlite_schema_cursor, emit_open_sqlite_schema_cursor,
            open_sqlite_schema_for_write,
        },
        sequence::emit_disk_read_nextval,
    },
    util::renamed_automatic_index_name,
    vdbe::{builder::ProgramBuilder, insn::Insn},
    vtab::VirtualTable,
    Connection, LimboError, Result, SymbolTable, Value, MAIN_DB_ID,
};
use std::{cell::Cell, sync::Arc};

/// Where a dialect stores the objects of a database. DDL translation
/// creates and fills the B-trees; the catalog stores what describes them.
///
/// A catalog that does a part of its work as another catalog does it writes the
/// methods where it differs, and forwards the others to that catalog with
/// `#[turso_macros::delegate(to = ..)]`.
#[turso_macros::delegatable(module = crate::dialect::catalog)]
pub trait Catalog: Send + Sync {
    /// Emits the bytecode that stores `cmd`, in the transaction of the
    /// statement being compiled.
    fn emit(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        cmd: &CatalogCmd<'_>,
    ) -> Result<()>;

    /// Emits the bytecode of a statement about an object that only this catalog knows, such as
    /// PostgreSQL's `CREATE TYPE mood AS ENUM ('sad', 'ok')`. Core takes the write lock
    /// and changes the schema cookie only for [`CatalogEffect::ChangesCatalog`].
    fn emit_dialect_statement(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        statement: &ast::DialectStatement,
    ) -> Result<CatalogEffect>;

    /// Emits the bytecode that stores what `statement` changes: roles,
    /// owners, privileges or policies. A catalog that stores none refuses
    /// `CREATE ROLE`, `DROP ROLE`, `GRANT role TO role`, `ALTER ... OWNER TO`,
    /// `ALTER SEQUENCE ... OWNED BY`, `GRANT`, `REVOKE`,
    /// `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`, `CREATE POLICY` and
    /// `DROP POLICY`.
    fn emit_access(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        statement: &AccessStatement<'_>,
    ) -> Result<()> {
        let _ = (program, ctx);
        Err(statement.not_supported())
    }

    /// Steps that read this catalog's own tables while a schema is loaded.
    /// The loader runs them after its own steps, at open and at reload.
    ///
    /// The engine has no table for namespaces. A catalog that accepts
    /// [`CatalogCmd::CreateSchema`] stores the namespaces in a table of its
    /// own, reads their `(id, name)` rows in a step, and gives them to
    /// [`Schema::load_namespace_names`]. The catalog of a dialect that
    /// supports namespaces must have such a step: the views of the schema
    /// rows are built only when the namespaces have their names.
    fn load_steps(&self) -> Vec<Box<dyn LoadStep>> {
        Vec::new()
    }

    /// Adds the object that `row` describes to `schema`. Each read of stored schema rows
    /// calls it for each row: the open of a database, a reload of the schema, and the
    /// statement that just stored the row, such as `CREATE TABLE`. An object that needs
    /// other rows first, such as an index or a view, goes to `unbuilt`, and
    /// [`Catalog::build_views_and_indexes`] builds it later. `resolve_attached_db` gives
    /// the id of the attached database that a name is for. `dialect` is the dialect of
    /// the database. It must not run SQL.
    fn add_stored_row(
        &self,
        schema: &mut Schema,
        row: &StoredSchemaRow<'_>,
        syms: &SymbolTable,
        unbuilt: &mut UnbuiltViewsAndIndexes,
        resolve_attached_db: &dyn Fn(&str) -> Option<usize>,
        dialect: &dyn Dialect,
    ) -> Result<()>;

    /// Builds the objects that [`Catalog::add_stored_row`] put in `unbuilt`, when all
    /// rows are read. `mvcc_enabled` says that the rows can lack an automatic index of a
    /// table. With `bind` it also binds the expressions that the schema stores, and
    /// `bind` says who gets the error. It must not run SQL.
    fn build_views_and_indexes(
        &self,
        schema: &mut Schema,
        dialect: &crate::sync::Arc<dyn Dialect>,
        syms: &SymbolTable,
        unbuilt: UnbuiltViewsAndIndexes,
        mvcc_enabled: bool,
        bind: Option<StoredBindFailure>,
    ) -> Result<()>;

    /// Asks the catalog: "Did you save this expression of `table`, ready to use?"
    ///
    /// When a table is created, the dialect works out what each name and each operator
    /// in an expression means ([`CmdContext::analyze_new_expression`]). The result is
    /// the typed tree. PostgreSQL saves this tree in its catalog, in a column of the
    /// type `pg_node_tree`. A catalog that saved the tree of `expression` returns it
    /// here. Core then uses the tree, and does not read the SQL text of the expression
    /// again.
    ///
    /// In the tree that is returned, a column is its position in `table`.
    /// The answer is None when the catalog saved no tree. Core then reads the SQL text.
    /// This method must not run SQL.
    fn stored_analysis(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &crate::schema::BTreeTable,
        expression: SchemaExpression<'_>,
    ) -> Option<ast::Expr>;

    /// Applies `change` of `ALTER TABLE` to the definition that this catalog keeps for
    /// `table` in the place of the engine's table
    /// ([`crate::schema::BTreeTable::stored_definition`]). Nothing changes when the
    /// catalog keeps none. `dialect` is the dialect of the database. It must not run SQL.
    ///
    /// The other parts of `table` have the change already: the table has its new name,
    /// its new column or its new constraint. There is one exception. For
    /// `ALTER COLUMN ... SET` or `DROP` of a `DEFAULT` or of `NOT NULL`, the caller reads
    /// the changed column from the new definition
    /// ([`Catalog::own_definition_as_loaded`]), so `table` still has the old column.
    fn change_table_definition(
        &self,
        dialect: &dyn Dialect,
        table: &mut BTreeTable,
        change: &TableChange<'_>,
    ) -> Result<()>;

    /// `table` as a load reads the definition that this catalog keeps for it in the
    /// place of the engine's table. None when the catalog keeps none: the engine's table
    /// is then the definition. It must not run SQL.
    fn own_definition_as_loaded(
        &self,
        dialect: &dyn Dialect,
        schema: &Schema,
        table: &BTreeTable,
    ) -> Result<Option<BTreeTable>>;

    /// `table` as a load reads what this catalog stores for it, when the catalog stores
    /// the table under the name `stored_name`. A load can read fewer constraints than
    /// `table` has: for example, it keeps only the first of two UNIQUE constraints with
    /// the same columns. It must not run SQL.
    fn table_as_loaded(
        &self,
        dialect: &dyn Dialect,
        schema: &Schema,
        table: &BTreeTable,
        stored_name: &str,
    ) -> Result<BTreeTable>;

    /// The tables that hold the rows of this catalog that a schema needs before its other
    /// tables are built, such as PostgreSQL's `pg_type` and `pg_enum` rows for
    /// `CREATE TYPE`. Empty for SQLite. A schema load builds these tables and gives their
    /// rows to [`Catalog::apply_state_rows`] before it builds the other tables
    /// ([crate::schema::SchemaRowsPart]). MVCC log recovery gives it the rows of these
    /// tables that a transaction of the log changes.
    fn state_tables(&self) -> &'static [&'static str];

    /// Applies rows of [`Catalog::state_tables`] to the dialect's state of `schema`.
    /// A schema load gives it all rows of these tables. MVCC log recovery cannot run
    /// statements, so it gives it the changed rows of the log. SQLite asserts that `rows` is
    /// empty.
    fn apply_state_rows(&self, schema: &mut Schema, rows: &[SchemaStateRow]) -> Result<()>;

    /// Builds the schema that `stored` describes, for `connection`. MVCC calls it for
    /// each passive checkpoint and for the schema after log recovery. Log recovery also
    /// calls it with the rows of one table and its indexes, to get the order of the keys
    /// of an index. It must not run SQL, because no caller can run a statement.
    // FIXME: the catalog must also put `stored.schema_cookie` and
    // `stored.table_valued_functions` into the schema. No stored row describes them,
    // and they are not decisions of a catalog. A catalog that does not add the functions
    // loses `generate_series` after log recovery, with no error. A catalog outside core
    // cannot add them, because `Schema::add_table_valued_functions` is not public.
    // Only the catalog of SQLite builds a schema now, and each other catalog forwards to
    // it, so no database is affected. Before a catalog outside core builds a schema
    // itself, let the caller make the schema with these two parts and give it to this
    // method as `&mut Schema`. When each frontend adds its own table-valued functions
    // to a new schema, the list of functions is not needed here at all.
    fn build_schema(
        &self,
        connection: &crate::sync::Arc<Connection>,
        stored: &StoredSchema<'_>,
    ) -> Result<crate::sync::Arc<Schema>>;
}

/// The stored rows that describe a schema, and the parts of the schema that no row
/// describes. [`Catalog::build_schema`] builds the schema from them.
#[derive(Clone, Copy, turso_macros::KeepVisibility)]
pub struct StoredSchema<'a> {
    /// The rows of `sqlite_schema`, in the order of their rowids: all rows, or the rows
    /// of one table and its indexes.
    pub rows: &'a [StoredSchemaRow<'a>],
    /// The rows of the state tables of the catalog ([`Catalog::state_tables`]).
    #[keep_visibility("a catalog outside core reads it to build the schema")]
    pub state_rows: StateRows<'a>,
    #[keep_visibility("a catalog outside core reads it to build the schema")]
    pub schema_cookie: u32,
    /// The table-valued functions of the schema.
    #[keep_visibility("a catalog outside core reads it to build the schema")]
    pub table_valued_functions: &'a [crate::sync::Arc<VirtualTable>],
}

/// Says which expression of a table [`Catalog::stored_analysis`] asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaExpression<'a> {
    /// The condition of the CHECK constraint with this name.
    Check(&'a str),
    /// The DEFAULT of the column at this position.
    Default(usize),
    /// The expression of the generated column at this position.
    Generated(usize),
    /// A key of the index with the name `index` that is an expression.
    /// `expression` counts only such keys: 0 is the first of them.
    IndexKey { index: &'a str, expression: usize },
    /// The predicate of the partial index with this name.
    IndexPredicate(&'a str),
}

/// A row of `sqlite_schema`. That table has the root page of each B-tree, so each table
/// and each index has a row there in every dialect.
#[derive(Debug, Clone, Copy, turso_macros::KeepVisibility)]
pub struct StoredSchemaRow<'a> {
    /// `table`, `index`, `view` or `trigger`.
    pub kind: &'a str,
    pub name: &'a str,
    pub table_name: &'a str,
    /// The root page of the B-tree of the object, or the MVCC id of a B-tree that no
    /// checkpoint has written. 0 for an object without a B-tree.
    #[keep_visibility("a catalog outside core reads it to build the object")]
    pub root_page: i64,
    /// The text that the dialect stored for the object. None if it stored none.
    #[keep_visibility("a catalog outside core reads it to build the object")]
    pub definition: Option<&'a str>,
}

/// The rows of [`Catalog::state_tables`] that [`Catalog::build_schema`] gets.
#[derive(Debug, Clone, Copy)]
pub enum StateRows<'a> {
    /// No rows. This is the [`Schema::dialect_schema`] that has the rows already.
    Applied(Option<&'a crate::sync::Arc<dyn std::any::Any + Send + Sync>>),
    /// All rows at a snapshot.
    All(&'a [SchemaStateRow]),
}

/// The statement that a [`Catalog`] emits bytecode for. `schema` is the schema of
/// the main database, and `database_id` the database the statement changes.
pub struct CmdContext<'a> {
    pub connection: &'a Arc<Connection>,
    pub schema: &'a Schema,
    pub database_id: usize,
    pub origin: CmdOrigin,
    pub(crate) resolver: &'a Resolver<'a>,
    sqlite_schema_cursor: Cell<SqliteSchemaCursor>,
    sqlite_schema_rowid_reg: Cell<Option<usize>>,
}

impl<'a> CmdContext<'a> {
    pub(crate) fn new(
        connection: &'a Arc<Connection>,
        resolver: &'a Resolver<'a>,
        database_id: usize,
    ) -> Self {
        let origin = if connection.is_nested_stmt() || connection.is_mvcc_bootstrap_connection() {
            CmdOrigin::Engine
        } else {
            CmdOrigin::User
        };
        Self {
            connection,
            schema: resolver.schema(),
            database_id,
            origin,
            resolver,
            sqlite_schema_cursor: Cell::new(SqliteSchemaCursor::Unallocated),
            sqlite_schema_rowid_reg: Cell::new(None),
        }
    }

    /// Binds and types a domain CHECK constraint and returns the first error. Example: the
    /// `VALUE > 0` of `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`. A user function call
    /// must name its schema, as in a table CHECK.
    pub fn check_domain_constraint(&self, mut check: ast::Expr) -> Result<()> {
        crate::translate::expr::bind_domain_check(&mut check, false, self.resolver)
    }

    /// Binds and types a domain's DEFAULT and returns the first error. `column` has the domain's
    /// name and base type, as in PostgreSQL's cookDefault. Example: `CREATE DOMAIN d AS int
    /// DEFAULT true` fails. A user function call must name its schema, as in a domain CHECK.
    pub fn check_domain_default(
        &self,
        mut default: ast::Expr,
        column: &crate::schema::Column,
    ) -> Result<()> {
        use crate::translate::expr::{bind_column_default, DefaultBind};
        bind_column_default(&mut default, DefaultBind::Definition, column, self.resolver)
    }

    /// Binds and types the body of a new SQL function with the declared types, as PostgreSQL
    /// does with check_function_bodies on, and returns the first error.
    pub fn check_sql_function_body(
        &self,
        body: &ast::Expr,
        types: &ast::FunctionTypes,
    ) -> Result<()> {
        crate::translate::check_sql_function_body(body, types, self.resolver, self.connection)
    }

    /// Binds and types an expression that the statement will store, and keeps each SQL
    /// function call as a call. Catalogs read it to find dependencies, such as `f` in
    /// `DEFAULT f(1)`. Like [Connection::analyze_stored_expression], but with the statement's
    /// resolver, because the schema does not have the expression yet.
    pub fn analyze_new_expression(
        &self,
        namespace: NamespaceId,
        what: crate::AnalyzedExpression<'_>,
        expr: &ast::Expr,
    ) -> Result<ast::Expr> {
        let mut expr = expr.clone();
        let namespace = NamespaceRef {
            database_id: self.database_id,
            id: namespace,
        };
        crate::translate::expr::analyze_stored_expression(
            &mut expr,
            what,
            namespace,
            self.resolver,
        )?;
        Ok(expr)
    }

    /// Emits the bytecode that takes the next value of the sequence `name`
    /// of `namespace` in the main database, and returns the register that
    /// holds the value.
    ///
    /// Under MVCC a statement that changes the schema makes its transaction
    /// exclusive when it opens `sqlite_schema`, and that fails if another
    /// transaction committed after this one began. The sequence commits a
    /// transaction of its own when the outer one is not exclusive. So the
    /// cursor of `sqlite_schema` is opened first: the outer transaction is
    /// then exclusive, and the value is written in it. A rollback of that
    /// transaction gives the value back, which is safe because no other
    /// transaction can take a value in the meantime.
    pub fn emit_sequence_nextval(
        &self,
        program: &mut ProgramBuilder,
        namespace: NamespaceId,
        name: &str,
    ) -> Result<usize> {
        let sequence = self.schema.get_sequence(namespace, name).ok_or_else(|| {
            LimboError::InternalError(format!("the database has no sequence \"{name}\""))
        })?;
        self.sqlite_schema_cursor(program);
        let value_reg = program.alloc_register();
        emit_disk_read_nextval(
            program,
            self.resolver,
            NamespaceRef {
                database_id: MAIN_DB_ID,
                id: namespace,
            },
            name,
            sequence,
            value_reg,
        )?;
        Ok(value_reg)
    }

    /// The statement's cursor for writing `sqlite_schema` of the database
    /// it changes. The first call opens it.
    pub(crate) fn sqlite_schema_cursor(&self, program: &mut ProgramBuilder) -> usize {
        let cursor_id = match self.sqlite_schema_cursor.get() {
            SqliteSchemaCursor::Open(cursor_id) => return cursor_id,
            SqliteSchemaCursor::Allocated(cursor_id) => {
                emit_open_sqlite_schema_cursor(program, cursor_id, self.database_id);
                cursor_id
            }
            SqliteSchemaCursor::Unallocated => {
                open_sqlite_schema_for_write(program, self.resolver, self.database_id)
            }
        };
        self.sqlite_schema_cursor
            .set(SqliteSchemaCursor::Open(cursor_id));
        cursor_id
    }

    /// Gives the statement's `sqlite_schema` cursor its number now, for a
    /// statement whose cursor numbers depend on it, without opening it.
    /// [`Self::sqlite_schema_cursor`] opens it on its first call.
    pub(crate) fn alloc_sqlite_schema_cursor(&self, program: &mut ProgramBuilder) {
        assert!(
            self.sqlite_schema_cursor.get() == SqliteSchemaCursor::Unallocated,
            "the statement already has a sqlite_schema cursor"
        );
        let cursor_id = alloc_sqlite_schema_cursor(program, self.resolver, self.database_id);
        self.sqlite_schema_cursor
            .set(SqliteSchemaCursor::Allocated(cursor_id));
    }

    /// Closes the statement's `sqlite_schema` cursor. Emits nothing when no
    /// write opened it, which is the case for a catalog that stores no
    /// `sqlite_schema` row.
    pub(crate) fn close_sqlite_schema_cursor(&self, program: &mut ProgramBuilder) {
        if let SqliteSchemaCursor::Open(cursor_id) = self.sqlite_schema_cursor.get() {
            program.emit_insn(Insn::Close { cursor_id });
            self.sqlite_schema_cursor
                .set(SqliteSchemaCursor::Allocated(cursor_id));
        }
    }

    /// The statement's register for the rowid of a `sqlite_schema` row it
    /// deletes. The first call allocates it.
    pub(crate) fn sqlite_schema_rowid_reg(&self, program: &mut ProgramBuilder) -> usize {
        if let Some(reg) = self.sqlite_schema_rowid_reg.get() {
            return reg;
        }
        let reg = program.alloc_register();
        self.sqlite_schema_rowid_reg.set(Some(reg));
        reg
    }
}

/// The statement's `sqlite_schema` cursor. CREATE INDEX gives it its number
/// before the index cursor and opens it after CreateBtree, so a cursor can
/// have a number and no instruction that opens it yet.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SqliteSchemaCursor {
    Unallocated,
    Allocated(usize),
    Open(usize),
}

/// Whether a user runs the statement, or the engine for itself: a frontend
/// creating its own tables, VACUUM, the MVCC bootstrap connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmdOrigin {
    User,
    Engine,
}

/// What a DDL statement asks the catalog to store.
#[derive(Debug, Clone, Copy)]
pub enum CatalogCmd<'a> {
    CreateTable(CreateTable<'a>),
    CreateIndex(CreateIndex<'a>),
    DropIndex(DropIndex<'a>),
    CreateSequence(CreateSequence<'a>),
    DropSequence(DropSequence<'a>),
    DropTable(DropTable<'a>),
    CreateView(CreateView<'a>),
    CreateMaterializedView(CreateMaterializedView<'a>),
    DropView(DropView<'a>),
    RenameTable(RenameTable<'a>),
    RenameColumn(RenameColumn<'a>),
    AlterColumn(AlterColumn<'a>),
    ChangeColumn(ChangeColumn<'a>),
    AddColumn(AddColumn<'a>),
    DropColumn(DropColumn<'a>),
    AddConstraint(AddConstraint<'a>),
    CreateTrigger(CreateTrigger<'a>),
    DropTrigger(DropTrigger<'a>),
    CreateVirtualTable(CreateVirtualTable<'a>),
    CreateSchema(CreateSchema<'a>),
    DropSchema(DropSchema<'a>),
    CreateFunction(CreateFunction<'a>),
    DropFunction(DropFunction<'a>),
}

/// What a statement about an object that only the dialect's catalog knows does to the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogEffect {
    /// The bytecode of the statement writes rows of the catalog.
    ChangesCatalog,
    /// The statement has nothing to do, such as `DROP TYPE IF EXISTS` of a missing type.
    ChangesNothing,
}

/// A new table. The statement has already emitted the creation of its
/// B-tree and of the B-trees of its automatic indexes. `table` is the table
/// that the statement creates, as the schema will hold it after loading it,
/// with two differences: it has no root page yet, and its name still has the
/// prefix of its namespace. Use `name` for the table's name.
#[derive(Debug, Clone, Copy)]
pub struct CreateTable<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub written_name: &'a ast::Name,
    pub temporary: bool,
    pub if_not_exists: bool,
    pub body: &'a ast::CreateTableBody,
    pub table: &'a BTreeTable,
    pub text: TableText<'a>,
    pub root_reg: usize,
    pub automatic_indexes: &'a [AutomaticIndex],
}

/// The SQL text of a new table: the statement's, none because translation
/// changed the table (`Rewritten`), or the engine's for `AS SELECT`.
#[derive(Debug, Clone, Copy)]
pub enum TableText<'a> {
    Statement(&'a str),
    Rewritten,
    FromSelect(&'a str),
}

/// An object that depends on a relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dependent {
    pub object: DependentObject,
    /// The namespace and name of the relation that `object` depends on.
    pub depends_on: (NamespaceId, String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DependentObject {
    /// A view that reads the relation.
    View {
        namespace: NamespaceId,
        name: String,
    },
    /// A foreign key of the table `table` of `namespace`, another table,
    /// that references the relation. `constraint` is the name of the key as
    /// the dialect shows it.
    ForeignKey {
        namespace: NamespaceId,
        table: String,
        constraint: String,
    },
}

/// An index of a PRIMARY KEY or UNIQUE constraint, with the register that
/// holds its root page.
#[derive(Debug, Clone)]
pub struct AutomaticIndex {
    /// The name of the index in the schema of its namespace. Other catalog
    /// commands, such as [DropTable], name the index in the same way.
    pub name: String,
    pub root_reg: usize,
}

/// A new index. The statement has already emitted the creation of its
/// storage. `root_reg` has the root page of its B-tree, or 0 for an index
/// method that stores the index elsewhere.
#[derive(Debug, Clone, Copy)]
pub struct CreateIndex<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub written_name: &'a ast::Name,
    pub table: &'a str,
    pub written_table: &'a ast::Name,
    /// The name of the table as its CREATE statement wrote it. The row of
    /// the index stores it in tbl_name, as in SQLite.
    pub declared_table: &'a str,
    pub statement: &'a ast::Stmt,
    /// The statement text, in the dialect's syntax.
    pub input: &'a str,
    /// The index as the engine resolved the statement: which key is a
    /// column of the table and which is an expression. Its root page is not
    /// known yet.
    pub index: &'a Index,
    pub root_reg: usize,
}

/// An index that the statement drops.
#[derive(Debug, Clone, Copy)]
pub struct DropIndex<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
}

/// A new sequence. The statement has already emitted the creation of the
/// B-tree of its backing table, whose root page is in `root_reg`, and
/// inserts the table's initial row itself.
#[derive(Debug, Clone, Copy)]
pub struct CreateSequence<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub root_reg: usize,
    /// The sequence as the engine runs it.
    pub sequence: &'a crate::schema::Sequence,
    /// The integer type that the statement names.
    pub data_type: Option<&'a ast::Type>,
}

/// A sequence that is dropped, by `DROP SEQUENCE` or with the column that
/// owns it, before the statement destroys the B-tree of its backing table.
#[derive(Debug, Clone, Copy)]
pub struct DropSequence<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
}

/// A table that the statement drops, with its indexes, before the
/// statement destroys their B-trees. A sequence that a column of the table
/// owns gets a [`DropSequence`] of its own. `scratch_regs` are two
/// registers for the catalog to use. The statement allocates them because
/// Destroy later reuses the second, as in SQLite's bytecode.
#[derive(Debug, Clone, Copy)]
pub struct DropTable<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub is_virtual: bool,
    pub indexes: &'a [&'a str],
    pub scratch_regs: [usize; 2],
}

/// A new view.
#[derive(Debug, Clone, Copy)]
pub struct CreateView<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub written_name: &'a ast::Name,
    pub columns: &'a [ast::IndexedColumn],
    pub select: &'a ast::Select,
}

/// A new materialized view. The statement writes the engine tables that
/// hold the state of its maintenance itself.
#[derive(Debug, Clone, Copy)]
pub struct CreateMaterializedView<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub written_name: &'a ast::Name,
    pub columns: &'a [ast::IndexedColumn],
    pub select: &'a ast::Select,
    pub root_reg: usize,
}

/// A view or materialized view that the statement drops.
#[derive(Debug, Clone, Copy)]
pub struct DropView<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
}

/// A table that gets a new name in the same namespace. The `stored_` names
/// are the names in the table's schema rows.
#[derive(Debug, Clone, Copy)]
pub struct RenameTable<'a> {
    pub namespace: NamespaceId,
    pub old_name: &'a str,
    pub new_name: &'a str,
    pub written_old_name: &'a str,
    pub written_new_name: &'a str,
    pub is_virtual: bool,
    pub(crate) indexes: &'a [Arc<Index>],
    /// How the table names the indexes of its constraints.
    pub(crate) constraint_index_name: ConstraintIndexName,
    pub(crate) stored_old_name: &'a str,
    pub(crate) stored_new_name: &'a str,
    pub temp_triggers: &'a [TempTriggerOfRenamedTable],
    pub statement: &'a str,
}

impl<'a> RenameTable<'a> {
    /// The old and the new name of each automatic index of the table. An
    /// index with the name of its constraint keeps its name, so a table with
    /// such indexes has none.
    pub fn renamed_automatic_indexes(&self) -> impl Iterator<Item = (&'a str, String)> + '_ {
        let follows_table = self.constraint_index_name == ConstraintIndexName::TableAndNumber;
        self.indexes.iter().filter_map(move |index| {
            if !follows_table {
                return None;
            }
            let new_name = renamed_automatic_index_name(
                index.name.as_str(),
                self.stored_old_name,
                self.stored_new_name,
            )?;
            Some((index.name.as_str(), new_name))
        })
    }
}

/// A trigger of the temp database whose text names a renamed table, with
/// its new text.
#[derive(Debug, Clone)]
pub struct TempTriggerOfRenamedTable {
    pub name: String,
    pub sql: String,
    pub is_on_the_table: bool,
}

/// A column that gets a new name.
#[derive(Debug, Clone, Copy)]
pub struct RenameColumn<'a> {
    pub namespace: NamespaceId,
    pub table: &'a str,
    pub written_table_name: &'a str,
    pub old_name: &'a str,
    pub written_old_name: &'a str,
    pub new_name: &'a ast::Name,
    pub triggers: &'a [RewrittenTrigger],
    pub views: &'a [RewrittenView],
    pub statement: &'a str,
}

/// A trigger whose text names a renamed column, with its new text.
#[derive(Debug, Clone)]
pub struct RewrittenTrigger {
    pub namespace: NamespaceRef,
    pub name: String,
    pub sql: String,
}

/// A view whose text names a renamed column, with its new text.
#[derive(Debug, Clone)]
pub struct RewrittenView {
    pub namespace: NamespaceRef,
    pub name: String,
    pub sql: String,
}

/// A column that gets a new definition, and with it possibly a new name.
#[derive(Debug, Clone, Copy)]
pub struct AlterColumn<'a> {
    pub namespace: NamespaceId,
    pub table: &'a str,
    pub written_table_name: &'a str,
    pub old_name: &'a str,
    pub written_old_name: &'a str,
    pub definition: &'a ast::ColumnDefinition,
}

/// A column that gets or loses its default or its NOT NULL. `table` is the table with the
/// change.
#[derive(Debug, Clone, Copy)]
pub struct ChangeColumn<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub table: &'a BTreeTable,
    pub column_index: usize,
    pub change: &'a ast::ColumnChange,
    pub statement: &'a str,
}

/// A table that gets a new last column. `table` is the table with it.
#[derive(Debug, Clone, Copy)]
pub struct AddColumn<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub table: &'a BTreeTable,
    /// The new column as the statement defines it, with the names of its
    /// constraints.
    pub definition: &'a ast::ColumnDefinition,
    pub statement: &'a str,
}

/// A table that gets a new constraint. `table` is the table with the new
/// constraint. A new UNIQUE constraint has an automatic index that enforces it.
/// The statement creates the storage of that index before it gives this command
/// to the catalog.
#[derive(Debug, Clone, Copy)]
pub struct AddConstraint<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub table: &'a BTreeTable,
    /// The name of the new constraint, None when the statement gave none.
    pub constraint_name: Option<&'a str>,
    /// The automatic index of a new UNIQUE constraint.
    pub automatic_index: Option<&'a AutomaticIndex>,
    /// The set of a new UNIQUE constraint, one of the sets of `table`.
    pub unique_set: Option<&'a UniqueSet>,
    pub statement: &'a str,
}

/// A table that loses a column. `table` is the table without it.
#[derive(Debug, Clone, Copy)]
pub struct DropColumn<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub table: &'a BTreeTable,
    /// The position that the dropped column had in the table.
    pub column_index: usize,
    pub statement: &'a str,
}

/// A new trigger on `table`. A trigger of the temp database can be on a
/// table of another database, so the table comes with its own database.
/// `name` and `table` are the names as the statement wrote them.
#[derive(Debug, Clone, Copy)]
pub struct CreateTrigger<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
    pub table_namespace: NamespaceRef,
    pub table: &'a str,
    pub sql: &'a str,
}

/// A trigger that the statement drops.
#[derive(Debug, Clone, Copy)]
pub struct DropTrigger<'a> {
    pub namespace: NamespaceId,
    pub name: &'a str,
}

/// A new virtual table of the main database. It has no B-tree: its module
/// stores it.
#[derive(Debug, Clone, Copy)]
pub struct CreateVirtualTable<'a> {
    pub name: &'a str,
    pub sql: &'a str,
}

/// A new namespace of the main database. The catalog stores the namespace
/// and puts its id, which is not 0, into the register `id_reg`.
#[derive(Debug, Clone, Copy)]
pub struct CreateSchema<'a> {
    pub id_reg: usize,
    pub name: &'a str,
}

/// A namespace that the statement drops. The statement has dropped its
/// objects already.
#[derive(Debug, Clone, Copy)]
pub struct DropSchema<'a> {
    pub id: NamespaceId,
    pub name: &'a str,
}

/// A function that a user defines, which `CREATE [OR REPLACE] FUNCTION`
/// creates or replaces. The engine does not store functions: a catalog that
/// stores none refuses the statement.
#[derive(Debug, Clone, Copy)]
pub struct CreateFunction<'a> {
    pub or_replace: bool,
    pub name: &'a ast::QualifiedName,
    pub argument_count: usize,
    /// The text of the statement in the frontend's syntax.
    pub sql: &'a str,
}

/// The functions that `DROP FUNCTION` names. A catalog that stores no
/// functions refuses the statement.
#[derive(Debug, Clone, Copy)]
pub struct DropFunction<'a> {
    pub if_exists: bool,
    pub functions: &'a [ast::FunctionSignature],
}

/// A statement about roles, ownership, privileges or row-level security.
/// The engine stores none of these; the dialect's catalog does all of the
/// work in [`Catalog::emit_access`].
#[derive(Debug, Clone, Copy)]
pub enum AccessStatement<'a> {
    /// Whom the relation belongs to from now on.
    ChangeOwner {
        namespace: NamespaceId,
        name: &'a str,
        owner: &'a NewOwner,
    },
    /// `GRANT privileges ON relations TO grantees`, or `REVOKE privileges ON
    /// relations FROM grantees` when `revoke` is set.
    Grant {
        revoke: bool,
        relations: &'a [RelationName],
        privileges: &'a [GrantedPrivilege],
        grantees: &'a [Grantee],
    },
    /// `GRANT privileges ON SCHEMA schemas TO grantees`, or `REVOKE` when
    /// `revoke` is set. The schemas are namespaces of the main database.
    GrantSchemas {
        revoke: bool,
        schemas: &'a [NamespaceId],
        privileges: &'a [Privilege],
        grantees: &'a [Grantee],
    },
    /// `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`, or `DISABLE` when
    /// `enabled` is false.
    SetRowSecurity {
        namespace: NamespaceId,
        name: &'a str,
        enabled: bool,
    },
    /// `CREATE POLICY` on table `name`. Its expressions refer to the
    /// table's columns by their unqualified names.
    CreatePolicy {
        namespace: NamespaceId,
        name: &'a str,
        policy: &'a ast::CreatePolicy,
    },
    /// `DROP POLICY policy_name ON name`.
    DropPolicy {
        namespace: NamespaceId,
        name: &'a str,
        policy_name: &'a str,
        if_exists: bool,
    },
    /// `CREATE ROLE name`: a role that is not a superuser and cannot log in.
    CreateRole {
        name: &'a str,
        options: &'a ast::RoleOptions,
    },
    /// `DROP ROLE roles`, which also ends the roles' memberships.
    /// `if_exists` skips a role that does not exist.
    DropRole {
        if_exists: bool,
        roles: &'a [Grantee],
    },
    /// `GRANT roles TO grantees`, which makes each grantee a member of each
    /// role, or `REVOKE roles FROM grantees` when `revoke` is set.
    GrantRole {
        revoke: bool,
        roles: &'a [String],
        grantees: &'a [Grantee],
    },
}

impl AccessStatement<'_> {
    /// The error of a dialect that stores no roles, owners, privileges or
    /// policies.
    pub fn not_supported(&self) -> LimboError {
        let message = match self {
            Self::ChangeOwner {
                owner: NewOwner::Role(_),
                ..
            } => "ALTER ... OWNER TO is not supported".to_string(),
            Self::ChangeOwner {
                owner: NewOwner::Column(_),
                ..
            } => "ALTER SEQUENCE ... OWNED BY is not supported".to_string(),
            Self::Grant { revoke, .. } => {
                format!("{} is not supported", grant_or_revoke(*revoke))
            }
            Self::GrantSchemas { revoke, .. } => {
                format!("{} on schemas is not supported", grant_or_revoke(*revoke))
            }
            Self::SetRowSecurity { .. } | Self::CreatePolicy { .. } | Self::DropPolicy { .. } => {
                "row-level security is not supported".to_string()
            }
            Self::CreateRole { .. } => "CREATE ROLE is not supported".to_string(),
            Self::DropRole { .. } => "DROP ROLE is not supported".to_string(),
            Self::GrantRole { revoke, .. } => format!(
                "{} of role membership is not supported",
                grant_or_revoke(*revoke)
            ),
        };
        LimboError::ParseError(message)
    }
}

fn grant_or_revoke(revoke: bool) -> &'static str {
    if revoke {
        "REVOKE"
    } else {
        "GRANT"
    }
}

/// A relation of the main database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationName {
    pub namespace: NamespaceId,
    pub name: String,
}

/// A privilege that a `GRANT` gives on relations or a `REVOKE` takes away,
/// as PostgreSQL's `AccessPriv` has it: on the columns `columns` of each
/// relation, or on the whole of each relation when there are none. The
/// column names are normalized. The dialect checks that each relation has
/// the columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantedPrivilege {
    pub privilege: Privilege,
    pub columns: Vec<String>,
}

/// What a statement's bytecode did to the dialect's tables. The dialect
/// puts one in [`Insn::CatalogApply`](crate::Insn::CatalogApply) after the
/// instructions that write the rows.
pub trait CatalogApply: std::fmt::Debug + Send + Sync {
    /// Makes the same change to the dialect's state in `schema`. `values`
    /// are the values of the registers the instruction names, in the same
    /// order.
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()>;
}

/// Whether [`Insn::CatalogApply`](crate::Insn::CatalogApply) binds stored expressions
/// again after the change. Example: `CREATE OR REPLACE FUNCTION f` changes the body that a
/// bound `DEFAULT f(1)` has inlined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundExpressions {
    /// The change does not touch what a bound expression reads.
    Keep,
    /// Bind every stored expression again ([`Schema::bind_schema_expressions_again`]).
    /// If one fails, the instruction fails and the schema stays as it was.
    BindAgain,
}

/// Whom a relation belongs to after an [`AccessStatement::ChangeOwner`].
#[derive(Debug, Clone)]
pub enum NewOwner {
    /// A column of a table of the same namespace, as `ALTER SEQUENCE ...
    /// OWNED BY table.column` names one for a sequence, or no column. What a
    /// table owns changes owner with it, and not on its own.
    Column(Option<OwnerColumn>),
    /// A role, as `ALTER ... OWNER TO` names one.
    Role(RoleSpec),
}

/// The column that owns a sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerColumn {
    pub table: String,
    pub column: String,
}
