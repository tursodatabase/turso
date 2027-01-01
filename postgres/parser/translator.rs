// PostgreSQL AST to Turso AST translator
//
// This module translates pg_query's PostgreSQL AST into Turso's SQL AST
// representation, handling the semantic differences between PostgreSQL and SQLite.

use crate::errcodes::{
    ERRCODE_DUPLICATE_ALIAS, ERRCODE_DUPLICATE_COLUMN, ERRCODE_DUPLICATE_OBJECT,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_COLUMN_REFERENCE,
    ERRCODE_INVALID_GRANT_OPERATION, ERRCODE_INVALID_OBJECT_DEFINITION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_SCHEMA_DEFINITION,
    ERRCODE_INVALID_TABLE_DEFINITION, ERRCODE_RESERVED_NAME, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_PARAMETER,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WINDOWING_ERROR,
};
use crate::names::{extract_key_columns, is_pg_catalog, schema_qualifier, strip_mangled_prefix};
use crate::pg_query;
use crate::policy_condition::written_condition;
use crate::ParseError;
use pg_query::protobuf::JoinType as PgJoinType;
use pg_query::{NodeRef, ParseResult};
use turso_ast as ast;
use turso_ast::GroupBy;

mod type_names;

/// Result of translating a PostgreSQL command, which may include
/// prerequisite statements (e.g., implicit CREATE SEQUENCE for serial columns).
#[derive(Debug)]
pub struct TranslateResult {
    /// Prerequisite statements that must be executed before the main command.
    /// For example, serial columns generate implicit CREATE SEQUENCE statements.
    pub prereqs: Vec<ast::Stmt>,
    /// The main translated command.
    pub cmd: ast::Cmd,
    /// Statements that run after the main command, as `ALTER SEQUENCE ...
    /// OWNED BY` does for a serial column's sequence, which belongs to the
    /// table once the table exists.
    pub postreqs: Vec<ast::Stmt>,
    /// The sequences of the serial columns of a CREATE TABLE statement.
    pub serial_sequences: Vec<SerialSequence>,
    /// The names that the translation chose for the constraints that CREATE
    /// TABLE or ALTER TABLE ADD CONSTRAINT adds without a name, in the order
    /// of the text. Each `usize` is the byte offset in the statement text
    /// where the constraint starts. A name depends on the other constraints
    /// of the schema, and the schema can change before the text is
    /// translated again: when the connection prepares the statement again,
    /// or when the schema loads the stored text of the table. So the text
    /// must name the constraints.
    pub chosen_constraint_names: Vec<(usize, String)>,
}

/// The sequence of a serial column of a CREATE TABLE statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerialSequence {
    pub column: String,
    /// The schema the sequence is in: the table's.
    pub schema: String,
    /// The sequence's bare name.
    pub name: String,
    options: SequenceOptions,
}

/// Whether a schema, by name, has a relation of a name.
type RelationNameCheck = Box<dyn Fn(&str, &str) -> bool>;

/// A function that returns what the schema of a table uses a name for. Its
/// arguments are the name of the schema if the statement gives one, the name of
/// the table, and the name to check.
type ConstraintNameCheck = Box<dyn Fn(Option<&str>, &str, &str) -> NameUse>;

/// What the schema of a table already uses a name for. CREATE TABLE and ALTER
/// TABLE ADD CONSTRAINT use this to choose the name of a new constraint. ALTER
/// TABLE ADD CONSTRAINT also uses it to refuse the name that the statement
/// gives.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NameUse {
    /// A table, index, view or sequence of the schema has the name.
    pub relation: bool,
    /// A constraint of a table of the schema has the name.
    pub constraint: bool,
    /// A constraint of the table itself has the name.
    pub constraint_of_table: bool,
}

/// Translates a PostgreSQL query into Turso's AST
#[derive(Default)]
pub struct PostgreSQLTranslator {
    /// `TranslateResult::chosen_constraint_names` of the translation.
    chosen_constraint_names: std::cell::RefCell<Vec<(usize, String)>>,
    /// None when nothing is known about the schema, as in tests.
    relation_name_is_taken: Option<RelationNameCheck>,
    /// Generated columns already present in the table, used for ADD COLUMN validation.
    existing_generated_columns: Vec<String>,
    /// None when nothing is known about the schema, as in tests.
    constraint_name_use: Option<ConstraintNameCheck>,
    /// True when CREATE TABLE drops a UNIQUE constraint that repeats the PRIMARY KEY columns.
    merges_unique_with_primary_key: bool,
    /// The types that PREPARE declares for `$1`, `$2` and so on.
    parameter_types: Vec<ast::Type>,
    /// Whether a table that is written without a schema is a table of pg_catalog.
    tables_are_catalogs: bool,
}

impl PostgreSQLTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    /// For the body of a built-in SQL function, which names a table of pg_catalog without the
    /// schema and each other table with it.
    pub fn for_built_in_function() -> Self {
        Self {
            tables_are_catalogs: true,
            ..Self::default()
        }
    }

    /// Sets the types that PREPARE declares for `$1`, `$2` and so on. Later ones have no type.
    pub fn with_parameter_types(mut self, types: Vec<ast::Type>) -> Self {
        self.parameter_types = types;
        self
    }

    /// A translator that names a serial column's sequence around the
    /// relations its schema has, asking `is_taken(schema, name)`.
    pub fn with_relation_name_check(
        mut self,
        is_taken: impl Fn(&str, &str) -> bool + 'static,
    ) -> Self {
        self.relation_name_is_taken = Some(Box::new(is_taken));
        self
    }

    /// Translate an `ALTER TABLE ... ADD COLUMN` or `ADD CONSTRAINT` of a
    /// table with these generated columns.
    pub fn with_existing_generated_columns(mut self, columns: Vec<String>) -> Self {
        self.existing_generated_columns = columns;
        self
    }

    /// A translator that chooses and checks the name of a constraint that ALTER
    /// TABLE ADD CONSTRAINT adds. `name_use(schema, table, name)` tells it what
    /// the schema of the table uses `name` for.
    pub fn with_constraint_name_check(
        mut self,
        name_use: impl Fn(Option<&str>, &str, &str) -> NameUse + 'static,
    ) -> Self {
        self.constraint_name_use = Some(Box::new(name_use));
        self
    }

    /// Drops each UNIQUE constraint that repeats the PRIMARY KEY, as PostgreSQL does.
    /// Example: `CREATE TABLE t (a int PRIMARY KEY UNIQUE)` creates one index.
    /// Only for statements: in stored text, such a constraint came from ALTER TABLE and must stay.
    pub fn with_unique_merged_into_primary_key(mut self) -> Self {
        self.merges_unique_with_primary_key = true;
        self
    }

    /// Build a `QualifiedName` from a PG `RangeVar`, preserving schema qualifier.
    fn qualified_name_from_range_var(
        &self,
        range_var: &pg_query::protobuf::RangeVar,
    ) -> Result<ast::QualifiedName, ParseError> {
        if !range_var.catalogname.is_empty() {
            return Err(ParseError::not_supported("a cross-database reference"));
        }
        let is_information_schema_view = range_var.schemaname == "information_schema"
            && is_information_schema_view(&range_var.relname);
        let mapped_name = if is_information_schema_view {
            format!("pg_information_schema_{}", range_var.relname)
        } else {
            range_var.relname.clone()
        };
        let name = exact_name(mapped_name);
        let alias = range_var
            .alias
            .as_ref()
            .filter(|a| !a.aliasname.is_empty())
            .map(|a| exact_name(&a.aliasname));
        let schema = if range_var.schemaname.is_empty() {
            self.tables_are_catalogs.then_some("main")
        } else {
            Some(schema_qualifier(&range_var.schemaname)?)
        };
        let mut qn = match schema {
            Some(schema) => ast::QualifiedName::fullname(exact_name(schema), name),
            None => ast::QualifiedName::single(name),
        };
        qn.alias = alias;
        Ok(qn)
    }

    /// Translate a PostgreSQL parse result into Turso's format.
    /// For statements that may generate prerequisites (e.g., serial columns),
    /// use `translate_with_prereqs` instead.
    pub fn translate(&self, parse_result: &ParseResult) -> Result<ast::Stmt, ParseError> {
        let translated = self.translate_with_prereqs(parse_result)?;
        let ast::Cmd::Stmt(stmt) = translated.cmd else {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "expected a PostgreSQL statement".to_string(),
            ));
        };
        Ok(stmt)
    }

    /// Translate a PostgreSQL parse result, returning both the main command
    /// and any prerequisite statements (e.g., implicit CREATE SEQUENCE for serial columns).
    pub fn translate_with_prereqs(
        &self,
        parse_result: &ParseResult,
    ) -> Result<TranslateResult, ParseError> {
        let nodes = parse_result.protobuf.nodes();
        let Some(node) = nodes.first() else {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "No statements found".to_string(),
            ));
        };
        // CREATE TABLE is special: serial columns generate prerequisite CREATE SEQUENCE stmts
        if let NodeRef::CreateStmt(create) = &node.0 {
            return self.translate_create_table_with_prereqs(create);
        }

        let cmd = match node.0 {
            NodeRef::ExplainStmt(explain) => self.translate_explain(explain)?,
            node => ast::Cmd::Stmt(self.translate_node(node)?),
        };

        Ok(TranslateResult {
            prereqs: vec![],
            cmd,
            postreqs: vec![],
            serial_sequences: vec![],
            chosen_constraint_names: self.chosen_constraint_names.take(),
        })
    }

    /// Translates EXPLAIN to core's `EXPLAIN QUERY PLAN`. The statement is typed as when it runs.
    // FIXME(pg-explain): prints core's plan (id, parent, notused, detail), not PostgreSQL's
    // "QUERY PLAN" tree. A printer of PostgreSQL's plan tree replaces this.
    fn translate_explain(
        &self,
        explain: &pg_query::protobuf::ExplainStmt,
    ) -> Result<ast::Cmd, ParseError> {
        if !explain.options.is_empty() {
            return Err(ParseError::not_supported("EXPLAIN with options"));
        }
        let query = explain
            .query
            .as_ref()
            .and_then(|query| query.node.as_ref())
            .expect("pg_query gives EXPLAIN a statement");
        Ok(ast::Cmd::ExplainQueryPlan {
            stmt: self.translate_node(query.to_ref())?,
            format: ast::EqpFormat::Text,
        })
    }

    fn translate_node(&self, node: NodeRef<'_>) -> Result<ast::Stmt, ParseError> {
        Ok(match node {
            NodeRef::SelectStmt(select) => {
                // Top-level SELECT ... INTO is PG's legacy spelling of
                // CREATE TABLE AS.
                if select.into_clause.is_some() {
                    self.translate_select_into(select)?
                } else {
                    let select_ast = self.translate_select(select)?;
                    ast::Stmt::Select(select_ast)
                }
            }
            NodeRef::InsertStmt(insert) => self.translate_insert(insert)?,
            NodeRef::UpdateStmt(update) => self.translate_update(update)?,
            NodeRef::DeleteStmt(delete) => self.translate_delete(delete)?,
            NodeRef::TransactionStmt(txn) => self.translate_transaction(txn)?,
            NodeRef::LockStmt(lock) => self.translate_lock(lock)?,
            NodeRef::DropStmt(drop) => self.translate_drop(drop)?,
            NodeRef::AlterTableStmt(alter) => self.translate_alter_table(alter)?,
            NodeRef::RenameStmt(rename) => self.translate_rename_stmt(rename)?,
            NodeRef::IndexStmt(idx) => self.translate_create_index(idx)?,
            NodeRef::TruncateStmt(truncate) => self.translate_truncate(truncate)?,
            NodeRef::ViewStmt(_) => self.translate_create_view()?,
            NodeRef::CreateTableAsStmt(ctas) => self.translate_create_table_as(ctas)?,
            NodeRef::CreateEnumStmt(_) => {
                return Err(ParseError::internal_error(
                    "the frontend runs CREATE TYPE ... AS ENUM itself",
                ))
            }
            NodeRef::AlterEnumStmt(_) => {
                return Err(ParseError::internal_error(
                    "the frontend runs ALTER TYPE ... VALUE itself",
                ))
            }
            NodeRef::CreateDomainStmt(_) => {
                return Err(ParseError::internal_error(
                    "the frontend runs CREATE DOMAIN itself",
                ))
            }
            NodeRef::CreateRoleStmt(role) => translate_create_role(role)?,
            NodeRef::CreatePolicyStmt(policy) => self.translate_create_policy(policy)?,
            NodeRef::GrantRoleStmt(grant) => translate_grant_role(grant)?,
            NodeRef::DropRoleStmt(drop) => ast::Stmt::DropRole {
                if_exists: drop.missing_ok,
                roles: role_list(&drop.roles, "DROP ROLE")?,
            },
            NodeRef::CopyStmt(_) => {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "COPY is handled at the postgres frontend layer".to_string(),
                ))
            }
            NodeRef::CreateSeqStmt(seq) => self.translate_create_sequence(seq)?,
            NodeRef::AlterSeqStmt(alter) => self.translate_alter_sequence(alter)?,
            // FIXME(pg-triggers): tursopg cannot run PL/pgSQL or C trigger functions, so it refuses
            // every trigger. Calling trigger functions from pg_trigger replaces this.
            NodeRef::CreateTrigStmt(_) => {
                return Err(ParseError::not_supported("CREATE TRIGGER"));
            }
            _ => {
                let error = ParseError::not_supported(node_ref_name(&node));
                return Err(match unsupported_statement_hint(&node) {
                    Some(hint) => error.with_hint(hint),
                    None => error,
                });
            }
        })
    }

    fn translate_lock(&self, lock: &pg_query::protobuf::LockStmt) -> Result<ast::Stmt, ParseError> {
        if lock.mode != 1 || lock.nowait {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "only LOCK IN ACCESS SHARE MODE without NOWAIT is supported".to_string(),
            ));
        }
        // FIXME(pg-lock): core has no table locks. LOCK only checks that each table exists
        // and that the role has a privilege on it. Real table locks replace this.
        let mut tables = lock
            .relations
            .iter()
            .map(|relation| match &relation.node {
                Some(pg_query::protobuf::node::Node::RangeVar(range_var)) => {
                    self.translate_range_var(range_var)
                }
                _ => Err(ParseError::internal_error(
                    "LOCK names a table that is not a RangeVar".to_string(),
                )),
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter();
        let first = tables
            .next()
            .ok_or_else(|| ParseError::internal_error("LOCK names no table".to_string()))?;
        Ok(ast::Stmt::Select(ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(
                        Box::new(ast::Expr::Literal(ast::Literal::Numeric("0".into()))),
                        // Typed statements need column names. PostgreSQL names this one `?column?`.
                        Some(ast::As::ImplicitColumnName(exact_name("?column?"))),
                    )],
                    from: Some(ast::FromClause {
                        select: Box::new(first),
                        joins: tables
                            .map(|table| ast::JoinedSelectTable {
                                operator: ast::JoinOperator::Comma,
                                table: Box::new(table),
                                constraint: None,
                            })
                            .collect(),
                    }),
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![],
                },
                compounds: vec![],
            },
            order_by: vec![],
            limit: Some(ast::Limit {
                expr: Box::new(ast::Expr::Literal(ast::Literal::Numeric("0".into()))),
                offset: None,
            }),
        }))
    }

    /// Translate a PostgreSQL CREATE TABLE statement into Turso AST.
    /// The table is not STRICT. STRICT tables are a SQLite feature.
    fn translate_create_table(
        &self,
        create: &pg_query::protobuf::CreateStmt,
    ) -> Result<(ast::Stmt, Vec<SerialSequence>), ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::ConstrType;

        let relation = create
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE TABLE missing table name"))?;

        let tbl_name = self.qualified_name_from_range_var(relation)?;

        reject_temporary(relation, "CREATE TEMPORARY TABLE")?;
        if create.partbound.is_some() || create.partspec.is_some() {
            return Err(ParseError::not_supported("table partitioning"));
        }
        if !create.inh_relations.is_empty() {
            return Err(ParseError::not_supported("CREATE TABLE ... INHERITS"));
        }
        if create.of_typename.is_some() {
            return Err(ParseError::not_supported("CREATE TABLE ... OF type"));
        }
        reject_table_storage_clauses(
            &create.options,
            &create.tablespacename,
            &create.access_method,
        )?;
        if matches!(
            pg_query::protobuf::OnCommitAction::try_from(create.oncommit),
            Ok(pg_query::protobuf::OnCommitAction::OncommitDeleteRows
                | pg_query::protobuf::OnCommitAction::OncommitDrop)
        ) {
            return Err(ParseError::not_supported("ON COMMIT DELETE ROWS / DROP"));
        }

        if create.table_elts.is_empty() {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "CREATE TABLE with no columns is not yet supported",
            ));
        }

        let mut columns = Vec::new();
        let mut table_constraints = Vec::new();
        // Collect implicit sequence names for serial columns
        let mut serial_sequences: Vec<SerialSequence> = Vec::new();

        let mut names = ConstraintNames::default();
        for elt in &create.table_elts {
            match &elt.node {
                Some(Node::Constraint(c)) => {
                    if !c.conname.is_empty() {
                        names.used.insert(c.conname.clone());
                    }
                }
                Some(Node::ColumnDef(col)) => {
                    for constraint in &col.constraints {
                        if let Some(Node::Constraint(c)) = &constraint.node {
                            if c.conname.is_empty() {
                                continue;
                            }
                            if c.contype == ConstrType::ConstrNotnull as i32 {
                                names.not_null.insert(c.conname.clone());
                            } else {
                                names.used.insert(c.conname.clone());
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        self.name_new_table_keys(relation, create, &mut names)?;

        // The columns of a table-level PK. PostgreSQL refuses a second PRIMARY KEY,
        // also when one is a column constraint.
        let is_primary = |node: &pg_query::protobuf::Node| {
            matches!(&node.node, Some(Node::Constraint(c))
                if ConstrType::try_from(c.contype) == Ok(ConstrType::ConstrPrimary))
        };
        let mut table_pk_columns = Vec::new();
        let mut primary_keys = 0;
        for elt in &create.table_elts {
            match &elt.node {
                Some(Node::Constraint(constraint)) if is_primary(elt) => {
                    table_pk_columns = extract_key_columns(&constraint.keys)?;
                    primary_keys += 1;
                }
                Some(Node::ColumnDef(col)) => {
                    primary_keys += col.constraints.iter().filter(|c| is_primary(c)).count();
                }
                _ => {}
            }
        }
        if primary_keys > 1 {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_TABLE_DEFINITION,
                format!(
                    "multiple primary keys for table \"{}\" are not allowed",
                    tbl_name.name.as_str()
                ),
            ));
        }

        validate_generated_columns(
            &create.table_elts,
            relation,
            create.inh_relations.is_empty(),
            &[],
        )?;

        reject_restrict_reference_after_table_foreign_key_action(&create.table_elts)?;
        // A repeated column name is refused before a system column name, as in
        // MergeAttributes (tablecmds.c) and CheckAttributeNamesTypes (heap.c).
        // FIXME(pg-catalog): PostgreSQL looks up the column types between the two checks, so
        // `ctid nosuchtype` gives 42704 there and 42701 here. A type lookup here replaces this.
        let column_names: Vec<&str> = (create.table_elts.iter())
            .filter_map(|elt| match &elt.node {
                Some(Node::ColumnDef(col_def)) => Some(col_def.colname.as_str()),
                _ => None,
            })
            .collect();
        for (position, name) in column_names.iter().enumerate() {
            if column_names[..position].contains(name) {
                return Err(ParseError::sqlstate(
                    ERRCODE_DUPLICATE_COLUMN,
                    format!("column \"{name}\" specified more than once"),
                ));
            }
        }
        column_names
            .into_iter()
            .try_for_each(reject_system_column_name)?;
        for elt in &create.table_elts {
            let Some(ref inner) = elt.node else { continue };
            match inner {
                Node::ColumnDef(col_def) => {
                    let (col, foreign_keys) = self.translate_create_table_column(
                        col_def,
                        &table_pk_columns,
                        relation,
                        &tbl_name,
                        &mut serial_sequences,
                        &mut names,
                    )?;
                    columns.push(col);
                    // PostgreSQL applies the foreign keys of a table in the
                    // order in which it creates them, which is the order of
                    // the text. Turso, as SQLite, puts the keys of REFERENCES
                    // clauses before the FOREIGN KEY table constraints. As a
                    // table constraint, the key keeps its place in the text.
                    for fk in foreign_keys {
                        let columns = std::slice::from_ref(&col_def.colname);
                        table_constraints.push(self.pg_fk_to_table_constraint(&fk, columns));
                    }
                }
                Node::Constraint(constraint) => {
                    reject_constraint_attributes(constraint)?;
                    let contype =
                        ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined);
                    match contype {
                        ConstrType::ConstrPrimary => {
                            let pk_cols = extract_key_columns(&constraint.keys)?;
                            table_constraints.push(ast::NamedTableConstraint {
                                name: Some(names.key_name(constraint)),
                                constraint: ast::TableConstraint::PrimaryKey {
                                    columns: pk_cols
                                        .into_iter()
                                        .map(|c| ast::SortedColumn {
                                            expr: Box::new(ast::Expr::Id(exact_name(c))),
                                            order: None,
                                            nulls: None,
                                        })
                                        .collect(),
                                    auto_increment: false,
                                    conflict_clause: None,
                                },
                            });
                        }
                        ConstrType::ConstrUnique => {
                            table_constraints.push(ast::NamedTableConstraint {
                                name: Some(names.key_name(constraint)),
                                constraint: Self::unique_constraint(&extract_key_columns(
                                    &constraint.keys,
                                )?),
                            });
                        }
                        ConstrType::ConstrForeign => {
                            let mut fk = extract_foreign_key(constraint)?;
                            let columns = extract_key_columns(&constraint.fk_attrs)?;
                            fk.name = Some(self.new_table_constraint_name(
                                relation,
                                constraint,
                                Some(columns.join("_")),
                                "fkey",
                                &mut names.used,
                                &names.not_null,
                            ));
                            table_constraints.push(self.pg_fk_to_table_constraint(&fk, &columns));
                        }
                        ConstrType::ConstrCheck => {
                            if let Some(ref raw_expr) = constraint.raw_expr {
                                let expr = self.translate_expr(raw_expr)?;
                                table_constraints.push(ast::NamedTableConstraint {
                                    name: Some(exact_name(
                                        self.new_check_name(relation, constraint, &mut names),
                                    )),
                                    constraint: ast::TableConstraint::Check {
                                        expr: Box::new(expr),
                                        source: None,
                                    },
                                });
                            }
                        }
                        other => {
                            return Err(ParseError::not_supported(format!(
                                "table constraint {}",
                                constr_type_name(other)
                            )))
                        }
                    }
                }
                Node::TableLikeClause(_) => {
                    return Err(ParseError::not_supported("CREATE TABLE ... (LIKE ...)"))
                }
                other => {
                    return Err(ParseError::not_supported(format!(
                        "CREATE TABLE element {}",
                        node_ref_name(&other.to_ref())
                    )))
                }
            }
        }

        let stmt = ast::Stmt::CreateTable {
            temporary: false,
            if_not_exists: create.if_not_exists,
            tbl_name,
            body: ast::CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints: table_constraints,
                options: ast::TableOptions {
                    without_rowid_text: None,
                    strict_text: None,
                },
            },
        };
        Ok((stmt, serial_sequences))
    }

    /// Translate CREATE TABLE, generating prerequisite CREATE SEQUENCE statements
    /// for any serial columns. The sequences go to the namespace of the table,
    /// which the column defaults name too, so they stay bound to the table
    /// whatever `search_path` is later.
    fn translate_create_table_with_prereqs(
        &self,
        create: &pg_query::protobuf::CreateStmt,
    ) -> Result<TranslateResult, ParseError> {
        let merged;
        let create = if self.merges_unique_with_primary_key {
            let mut copy = create.clone();
            crate::stored_table::merge_unique_with_primary_key(&mut copy);
            merged = copy;
            &merged
        } else {
            create
        };
        let (stmt, serial_sequences) = self.translate_create_table(create)?;
        let ast::Stmt::CreateTable { tbl_name, .. } = &stmt else {
            unreachable!("translate_create_table returns a CREATE TABLE statement");
        };
        let namespace = serial_sequence_namespace(tbl_name);

        let prereqs = serial_sequences
            .iter()
            .map(|sequence| ast::Stmt::CreateSequence {
                if_not_exists: false,
                seq_name: ast::QualifiedName::fullname(
                    exact_name(&namespace),
                    exact_name(&sequence.name),
                ),
                start: sequence.options.start,
                increment: sequence.options.increment,
                min_value: sequence.options.min_value,
                max_value: sequence.options.max_value,
                cycle: sequence.options.cycle,
                data_type: Some(sequence.options.data_type.ast_type()),
            })
            .collect();
        // PostgreSQL links a serial column's sequence to the column once the
        // table exists, so the sequence belongs to the table.
        let postreqs = serial_sequences
            .iter()
            .map(|sequence| ast::Stmt::AlterSequenceOwnedBy {
                seq_name: ast::QualifiedName::fullname(
                    exact_name(&namespace),
                    exact_name(&sequence.name),
                ),
                owner: Some((tbl_name.clone(), exact_name(&sequence.column))),
            })
            .collect();

        Ok(TranslateResult {
            prereqs,
            cmd: ast::Cmd::Stmt(stmt),
            postreqs,
            serial_sequences,
            chosen_constraint_names: self.chosen_constraint_names.take(),
        })
    }

    /// Translates `ALTER SEQUENCE name OWNED BY { table.column | NONE }`, the
    /// one ALTER SEQUENCE form supported.
    fn translate_alter_sequence(
        &self,
        alter: &pg_query::protobuf::AlterSeqStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::node::Node;

        let Some(sequence) = &alter.sequence else {
            return Err(ParseError::internal_error(
                "ALTER SEQUENCE: missing name".to_string(),
            ));
        };
        if alter.missing_ok {
            return Err(ParseError::not_supported("ALTER SEQUENCE IF EXISTS"));
        }
        let seq_name = self.qualified_name_from_range_var(sequence)?;
        let mut owner = None;
        for option in &alter.options {
            let Some(Node::DefElem(elem)) = option.node.as_ref() else {
                continue;
            };
            if elem.defname != "owned_by" {
                let error = ParseError::not_supported(format!(
                    "ALTER SEQUENCE {}",
                    elem.defname.to_uppercase().replace('_', " ")
                ));
                return Err(if elem.defname == "restart" {
                    error.with_hint("Run SELECT setval('seq', n, false), where n is the value to restart at; the next nextval returns n.")
                } else {
                    error
                });
            }
            let Some(Node::List(list)) = elem.arg.as_ref().and_then(|arg| arg.node.as_ref()) else {
                return Err(ParseError::internal_error(
                    "ALTER SEQUENCE OWNED BY: invalid owner".to_string(),
                ));
            };
            let names = extract_key_columns(&list.items)?;
            owner = Some(match names.as_slice() {
                [none] if none.eq_ignore_ascii_case("none") => None,
                [table, column] => Some((
                    ast::QualifiedName::single(exact_name(table)),
                    exact_name(column),
                )),
                [schema, table, column] => Some((
                    ast::QualifiedName::fullname(exact_name(schema), exact_name(table)),
                    exact_name(column),
                )),
                [_] => {
                    return Err(ParseError::syntax_error("invalid OWNED BY option")
                        .with_hint("Specify OWNED BY table.column or OWNED BY NONE."))
                }
                _ => {
                    return Err(ParseError::not_supported(
                        "OWNED BY with four or more name parts",
                    ))
                }
            });
        }
        let Some(owner) = owner else {
            return Err(ParseError::not_supported("ALTER SEQUENCE without OWNED BY"));
        };
        Ok(ast::Stmt::AlterSequenceOwnedBy { seq_name, owner })
    }

    /// Translate a single PG column definition for CREATE TABLE to a Turso AST ColumnDefinition.
    /// Handles SERIAL/BIGSERIAL as NOT NULL + DEFAULT nextval(), column-level PK, and type mapping.
    /// Returns the foreign key of the column's REFERENCES clause apart from the definition.
    fn translate_create_table_column(
        &self,
        col_def: &pg_query::protobuf::ColumnDef,
        table_pk_columns: &[String],
        relation: &pg_query::protobuf::RangeVar,
        tbl_name: &ast::QualifiedName,
        serial_sequences: &mut Vec<SerialSequence>,
        names: &mut ConstraintNames,
    ) -> Result<(ast::ColumnDefinition, Vec<PgForeignKey>), ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::ConstrType;

        let name = col_def.colname.clone();
        let (col_type, serial_type) = self.translate_column_type(col_def)?;
        let is_serial = serial_type.is_some();

        // Serial does NOT imply PRIMARY KEY in PostgreSQL
        let mut is_primary_key = false;
        let mut pk_conname: Option<ast::Name> = None;
        let mut is_not_null = col_def.is_not_null || is_serial;
        let mut not_null_conname: Option<&str> = None;
        let mut is_unique = false;
        let mut unique_conname: Option<ast::Name> = None;
        let mut default_expr: Option<ast::Expr> = None;
        let mut foreign_keys: Vec<PgForeignKey> = Vec::new();
        let mut check_constraints = Vec::new();
        let mut stored_generated_constraint: Option<ast::NamedColumnConstraint> = None;
        let mut identity = None;
        let mut has_identity = false;
        let mut explicit_default = false;
        let mut explicit_null = false;

        for constraint_node in &col_def.constraints {
            let Some(Node::Constraint(constraint)) = &constraint_node.node else {
                return Err(ParseError::internal_error(
                    "unexpected column constraint node",
                ));
            };
            reject_constraint_attributes(constraint)?;
            let contype = ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined);
            match contype {
                ConstrType::ConstrPrimary => {
                    is_primary_key = true;
                    pk_conname = Some(names.key_name(constraint));
                }
                ConstrType::ConstrNotnull => {
                    is_not_null = true;
                    record_not_null_name(&mut not_null_conname, constraint)?;
                }
                ConstrType::ConstrUnique => {
                    is_unique = true;
                    // The UNIQUE constraints of the column share one index and
                    // one name.
                    unique_conname.get_or_insert_with(|| names.key_name(constraint));
                }
                ConstrType::ConstrDefault => {
                    let raw_expr = constraint
                        .raw_expr
                        .as_ref()
                        .ok_or_else(|| ParseError::internal_error("DEFAULT missing expression"))?;
                    if explicit_default {
                        return Err(ParseError::syntax_error(format!(
                            "multiple default values specified for column \"{name}\" of table \"{}\"",
                            tbl_name.name.as_str()
                        )));
                    }
                    explicit_default = true;
                    default_expr = Some(self.translate_default_expr(raw_expr)?);
                }
                ConstrType::ConstrCheck => {
                    if let Some(ref raw_expr) = constraint.raw_expr {
                        check_constraints.push(ast::NamedColumnConstraint {
                            name: Some(exact_name(
                                self.new_check_name(relation, constraint, names),
                            )),
                            constraint: ast::ColumnConstraint::Check {
                                expr: Box::new(self.translate_expr(raw_expr)?),
                                source: None,
                            },
                        });
                    }
                }
                ConstrType::ConstrForeign => {
                    let mut fk = extract_foreign_key(constraint)?;
                    fk.name = Some(self.new_table_constraint_name(
                        relation,
                        constraint,
                        Some(name.clone()),
                        "fkey",
                        &mut names.used,
                        &names.not_null,
                    ));
                    foreign_keys.push(fk);
                }
                ConstrType::ConstrGenerated => {
                    stored_generated_constraint =
                        Some(self.translate_generated_constraint(constraint)?);
                }
                ConstrType::ConstrIdentity => {
                    if has_identity {
                        return Err(ParseError::syntax_error(format!(
                            "multiple identity specifications for column \"{name}\" of table \"{}\"",
                            tbl_name.name.as_str()
                        )));
                    }
                    if is_serial {
                        return Err(ParseError::syntax_error(format!(
                            "both default and identity specified for column \"{name}\" of table \"{}\"",
                            tbl_name.name.as_str()
                        )));
                    }
                    let Some(identity_type) = SequenceDataType::of_type(&col_type) else {
                        return Err(ParseError::sqlstate(
                            ERRCODE_INVALID_PARAMETER_VALUE,
                            "identity column type must be smallint, integer, or bigint",
                        ));
                    };
                    has_identity = true;
                    let (sequence_name, option_nodes) =
                        identity_sequence_name(&constraint.options, tbl_name)?;
                    let options = SequenceOptions::new(&option_nodes, Some(identity_type))?;
                    default_expr = Some(self.serial_default(
                        tbl_name,
                        &name,
                        sequence_name,
                        options,
                        serial_sequences,
                    )?);
                    is_not_null = true;
                    identity = Some(if constraint.generated_when == "a" {
                        ast::IdentityKind::Always
                    } else {
                        ast::IdentityKind::ByDefault
                    });
                }
                ConstrType::ConstrNull => explicit_null = true,
                ConstrType::ConstrAttrNotDeferrable | ConstrType::ConstrAttrImmediate => {}
                other => {
                    return Err(ParseError::not_supported(format!(
                        "column constraint {}",
                        constr_type_name(other)
                    )))
                }
            }
        }

        if has_identity && explicit_default {
            return Err(ParseError::syntax_error(format!(
                "both default and identity specified for column \"{name}\" of table \"{}\"",
                tbl_name.name.as_str()
            )));
        }
        // Serial and identity columns are NOT NULL, so an explicit NULL conflicts.
        if (has_identity || is_serial) && explicit_null {
            return Err(ParseError::syntax_error(format!(
                "conflicting NULL/NOT NULL declarations for column \"{name}\" of table \"{}\"",
                tbl_name.name.as_str()
            )));
        }

        // Build constraints list
        let mut constraints = Vec::new();
        constraints.extend(column_collation(col_def)?);

        // A serial column already gets a default, so a DEFAULT in the statement is a second one.
        if let Some(serial_type) = serial_type {
            if explicit_default {
                return Err(ParseError::syntax_error(format!(
                    "multiple default values specified for column \"{name}\" of table \"{}\"",
                    tbl_name.name.as_str()
                )));
            }
            default_expr = Some(self.serial_default(
                tbl_name,
                &name,
                None,
                SequenceOptions::new(&[], Some(serial_type))?,
                serial_sequences,
            )?);
        }

        // PRIMARY KEY. The table has no table-level key, because CREATE TABLE refuses two keys.
        if is_primary_key {
            constraints.push(ast::NamedColumnConstraint {
                name: pk_conname,
                constraint: ast::ColumnConstraint::PrimaryKey {
                    order: None,
                    conflict_clause: None,
                    auto_increment: false,
                },
            });
        }

        // PostgreSQL makes each PRIMARY KEY column NOT NULL. The PostgreSQL
        // catalog reads the name of the constraint from here.
        if is_not_null || is_primary_key || table_pk_columns.contains(&name) {
            constraints.push(ast::NamedColumnConstraint {
                name: not_null_conname.map(exact_name),
                constraint: ast::ColumnConstraint::NotNull {
                    nullable: false,
                    conflict_clause: None,
                },
            });
        }

        // UNIQUE
        if is_unique {
            constraints.push(ast::NamedColumnConstraint {
                name: unique_conname,
                constraint: ast::ColumnConstraint::Unique(None),
            });
        }

        // DEFAULT
        if let Some(expr) = default_expr {
            constraints.push(ast::NamedColumnConstraint {
                name: None,
                constraint: ast::ColumnConstraint::Default(Box::new(expr)),
            });
        }

        constraints.extend(check_constraints);

        if let Some(gen) = stored_generated_constraint {
            constraints.push(gen);
        }

        if let Some(kind) = identity {
            constraints.push(ast::NamedColumnConstraint {
                name: None,
                constraint: ast::ColumnConstraint::Identity(kind),
            });
        }

        Ok((
            ast::ColumnDefinition {
                col_name: exact_name(name),
                col_type: Some(col_type),
                constraints,
            },
            foreign_keys,
        ))
    }

    /// The column's type, and its sequence's integer type when the type is a serial name.
    /// Only an unqualified name is a serial name.
    fn translate_column_type(
        &self,
        col_def: &pg_query::protobuf::ColumnDef,
    ) -> Result<(ast::Type, Option<SequenceDataType>), ParseError> {
        use pg_query::protobuf::node::Node;

        let type_name = col_def
            .type_name
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("column definition missing type"))?;
        if type_name.setof {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_TABLE_DEFINITION,
                format!("column \"{}\" cannot be declared SETOF", col_def.colname),
            ));
        }
        let serial_type = match type_name.names.as_slice() {
            [name] if !type_name.pct_type => match &name.node {
                Some(Node::String(name)) => match name.sval.as_str() {
                    "smallserial" | "serial2" => Some(SequenceDataType::Smallint),
                    "serial" | "serial4" => Some(SequenceDataType::Integer),
                    "bigserial" | "serial8" => Some(SequenceDataType::Bigint),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        let mut col_type = self.translate_type_name(type_name)?;
        // attndims keeps the number of array bounds, though the type ignores it.
        col_type.array_dimensions = u32::try_from(type_name.array_bounds.len())
            .ok()
            .filter(|dimensions| *dimensions <= ast::MAX_ARRAY_DIMENSIONS)
            // FIXME(pg-array-dims): PostgreSQL takes any number of array bounds. Core
            // keeps at most MAX_ARRAY_DIMENSIONS. A wider attndims removes this.
            .ok_or_else(|| {
                ParseError::not_supported(format!(
                    "a column type with more than {} array bounds",
                    ast::MAX_ARRAY_DIMENSIONS
                ))
            })?;
        if let Some(serial_type) = serial_type {
            if col_type.array_dimensions > 0 {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "array of serial is not implemented",
                ));
            }
            // A modifier such as `serial(3)` stays, so the integer type refuses it.
            col_type.name = serial_type.ast_type().name;
        }
        Ok((col_type, serial_type))
    }

    /// The name of the sequence of serial column `column` of table
    /// `tbl_name`: `<table>_<column>_seq`, unless a
    /// relation of the table's schema has that name; then it is the first
    /// of `<table>_<column>_seq1`, `<table>_<column>_seq2`, ... that none
    /// has, as PostgreSQL names it.
    fn serial_sequence_name(&self, tbl_name: &ast::QualifiedName, column: &str) -> String {
        let default_name = default_serial_sequence_name(tbl_name, column);
        let Some(is_taken) = &self.relation_name_is_taken else {
            return default_name;
        };
        let schema = serial_sequence_namespace(tbl_name);
        let Ok(name) = available_object_name(tbl_name.name.as_str(), Some(column), "seq", |name| {
            Ok::<_, std::convert::Infallible>(is_taken(&schema, name))
        });
        name
    }

    /// Record the sequence of a serial or identity column and return the
    /// `nextval` default that draws from it.
    fn serial_default(
        &self,
        tbl_name: &ast::QualifiedName,
        column: &str,
        explicit_name: Option<SequenceName>,
        options: SequenceOptions,
        serial_sequences: &mut Vec<SerialSequence>,
    ) -> Result<ast::Expr, ParseError> {
        let (schema, seq_name) = match explicit_name {
            Some(SequenceName { schema, name }) => (
                schema.unwrap_or_else(|| serial_sequence_namespace(tbl_name)),
                name,
            ),
            None => {
                // Stored text names the sequence's schema for each serial column, so a loaded
                // table (mangled name) always names its sequence.
                if bare_table_name(tbl_name.name.as_str()) != tbl_name.name.as_str() {
                    return Err(ParseError::internal_error(format!(
                        "the stored text of table \"{}\" does not name the sequence of column \"{column}\"",
                        tbl_name.name.as_str()
                    )));
                }
                (
                    serial_sequence_namespace(tbl_name),
                    self.serial_sequence_name(tbl_name, column),
                )
            }
        };
        let sequence = [schema.as_str(), seq_name.as_str()];
        serial_sequences.push(SerialSequence {
            column: column.to_string(),
            schema: schema.clone(),
            name: seq_name.clone(),
            options,
        });
        // Same form as PostgreSQL: `pg_catalog.nextval('schema.seq'::pg_catalog.regclass)`.
        Ok(function_call(
            &qualified_function_name("pg_catalog", "nextval"),
            vec![ast::Expr::Cast {
                expr: Box::new(ast::Expr::Literal(ast::Literal::String(format!(
                    "'{}'",
                    crate::sequence_name_text(&sequence).replace('\'', "''")
                )))),
                type_name: Some(ast::Type {
                    namespace: None,
                    name: "regclass".to_string(),
                    size: None,
                    array_dimensions: 0,
                }),
            }],
        ))
    }

    /// Translates `GENERATED ALWAYS AS (expr) STORED` of a column.
    fn translate_generated_constraint(
        &self,
        constraint: &pg_query::protobuf::Constraint,
    ) -> Result<ast::NamedColumnConstraint, ParseError> {
        let raw_expr = constraint
            .raw_expr
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("GENERATED column missing expression"))?;
        // FIXME(pg-virtual-generated): PostgreSQL 18 makes generated columns VIRTUAL by default.
        // Core's virtual columns follow SQLite's rules, so only STORED is accepted.
        if constraint.generated_kind == "v" {
            return Err(ParseError::not_supported("a virtual generated column")
                .with_hint("Use GENERATED ALWAYS AS (...) STORED."));
        }
        Ok(ast::NamedColumnConstraint {
            name: None,
            constraint: ast::ColumnConstraint::Generated {
                generated_always: true,
                expr: Box::new(self.translate_expr(raw_expr)?),
                typ: Some(ast::GeneratedColumnType::Stored),
            },
        })
    }

    /// Convert a PgForeignKey to an AST ForeignKeyClause.
    fn pg_fk_to_fk_clause(&self, fk: &PgForeignKey) -> ast::ForeignKeyClause {
        let mut args = Vec::new();
        if let Some(ref action) = fk.on_delete {
            if let Some(act) = parse_ref_act(action) {
                args.push(ast::RefArg::OnDelete(act));
            }
        }
        if let Some(ref action) = fk.on_update {
            if let Some(act) = parse_ref_act(action) {
                args.push(ast::RefArg::OnUpdate(act));
            }
        }
        ast::ForeignKeyClause {
            tbl_name: exact_name(fk.ref_table.clone()),
            columns: fk
                .ref_columns
                .iter()
                .map(|c| ast::IndexedColumn {
                    col_name: exact_name(c.clone()),
                    collation_name: None,
                    order: None,
                })
                .collect(),
            args,
        }
    }

    /// Convert a PgForeignKey on the child columns `columns` to a table-level
    /// FOREIGN KEY constraint.
    fn pg_fk_to_table_constraint(
        &self,
        fk: &PgForeignKey,
        columns: &[String],
    ) -> ast::NamedTableConstraint {
        ast::NamedTableConstraint {
            name: fk.name.clone().map(exact_name),
            constraint: ast::TableConstraint::ForeignKey {
                columns: columns
                    .iter()
                    .map(|c| ast::IndexedColumn {
                        col_name: exact_name(c.clone()),
                        collation_name: None,
                        order: None,
                    })
                    .collect(),
                clause: self.pg_fk_to_fk_clause(fk),
                defer_clause: None,
            },
        }
    }

    fn translate_transaction(
        &self,
        txn: &pg_query::protobuf::TransactionStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::TransactionStmtKind;

        // Implementing AND CHAIN requires more than translation: on an
        // aborted block PostgreSQL still starts the chained transaction, and
        // the frontend's aborted-state redirect (tx_gate in
        // postgres/frontend/statement.rs) ends the block without chaining.
        // The and_chain_is_rejected_in_every_transaction_state test pins the
        // rejection and says what must change.
        if txn.chain {
            return Err(ParseError::not_supported("COMMIT/ROLLBACK AND CHAIN")
                .with_hint("Run COMMIT or ROLLBACK, then BEGIN with the same isolation level."));
        }
        check_transaction_options(&txn.options, true)?;

        match TransactionStmtKind::try_from(txn.kind) {
            Ok(TransactionStmtKind::TransStmtBegin | TransactionStmtKind::TransStmtStart) => {
                let access_mode = last_access_mode_option(&txn.options).map(|ro| {
                    if ro {
                        ast::AccessMode::ReadOnly
                    } else {
                        ast::AccessMode::ReadWrite
                    }
                });
                Ok(ast::Stmt::Begin {
                    typ: Some(ast::TransactionType::Concurrent),
                    name: None,
                    access_mode,
                })
            }
            Ok(TransactionStmtKind::TransStmtCommit) => Ok(ast::Stmt::Commit { name: None }),
            Ok(TransactionStmtKind::TransStmtRollback) => Ok(ast::Stmt::Rollback {
                tx_name: None,
                savepoint_name: None,
            }),
            Ok(TransactionStmtKind::TransStmtSavepoint) => Ok(ast::Stmt::Savepoint {
                name: exact_name(&txn.savepoint_name),
            }),
            Ok(TransactionStmtKind::TransStmtRelease) => Ok(ast::Stmt::Release {
                name: exact_name(&txn.savepoint_name),
            }),
            Ok(TransactionStmtKind::TransStmtRollbackTo) => Ok(ast::Stmt::Rollback {
                tx_name: None,
                savepoint_name: Some(exact_name(&txn.savepoint_name)),
            }),
            _ => Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("Unsupported transaction statement kind: {}", txn.kind),
            )),
        }
    }

    fn translate_create_policy(
        &self,
        policy: &pg_query::protobuf::CreatePolicyStmt,
    ) -> Result<ast::Stmt, ParseError> {
        let table = policy
            .table
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE POLICY: missing table"))?;
        let command = match policy.cmd_name.as_str() {
            "all" => ast::PolicyCommand::All,
            "select" => ast::PolicyCommand::Select,
            "insert" => ast::PolicyCommand::Insert,
            "update" => ast::PolicyCommand::Update,
            "delete" => ast::PolicyCommand::Delete,
            other => {
                return Err(ParseError::internal_error(format!(
                    "CREATE POLICY: unknown command {other}"
                )))
            }
        };
        if let Some(message) = refused_policy_clause(policy) {
            return Err(ParseError::sqlstate(ERRCODE_SYNTAX_ERROR, message));
        }
        let applied = |condition: &pg_query::protobuf::Node| {
            let mut condition = condition.clone();
            crate::policy_condition::applied_condition(&mut condition)?;
            self.translate_expr(&condition).map(Box::new)
        };
        let using_expr = policy.qual.as_deref().map(applied).transpose()?;
        let check_expr = policy.with_check.as_deref().map(applied).transpose()?;
        let using_sql = policy.qual.as_deref().map(written_condition).transpose()?;
        let check_sql = policy
            .with_check
            .as_deref()
            .map(written_condition)
            .transpose()?;
        Ok(ast::Stmt::CreatePolicy(Box::new(ast::CreatePolicy {
            policy_name: ast::Name::exact(policy.policy_name.clone()),
            tbl_name: self.qualified_name_from_range_var(table)?,
            permissive: policy.permissive,
            command,
            roles: policy_roles(policy)?.roles,
            using_expr,
            check_expr,
            using_sql,
            check_sql,
        })))
    }

    fn translate_alter_table(
        &self,
        alter: &pg_query::protobuf::AlterTableStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::AlterTableType;

        let relation = alter
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("ALTER TABLE missing table name"))?;
        let name = self.qualified_name_from_range_var(relation)?;

        if alter.cmds.len() > 1 {
            return Err(
                ParseError::not_supported("ALTER TABLE with multiple subcommands")
                    .with_hint("Run one ALTER TABLE statement per subcommand, in one transaction."),
            );
        }
        let cmd_node = alter
            .cmds
            .first()
            .ok_or_else(|| ParseError::internal_error("ALTER TABLE missing command"))?;
        let cmd = match &cmd_node.node {
            Some(Node::AlterTableCmd(cmd)) => cmd,
            _ => {
                return Err(ParseError::internal_error(
                    "ALTER TABLE: unexpected command node",
                ));
            }
        };

        let subtype = AlterTableType::try_from(cmd.subtype)
            .map_err(|_| ParseError::internal_error("ALTER TABLE: invalid subtype"))?;
        // OWNER TO works on every relation kind, so ALTER VIEW, ALTER
        // MATERIALIZED VIEW, ALTER SEQUENCE and ALTER INDEX reach it too.
        if subtype == AlterTableType::AtChangeOwner {
            let kind = match pg_query::protobuf::ObjectType::try_from(alter.objtype) {
                Ok(pg_query::protobuf::ObjectType::ObjectTable) => ast::RelationKind::Table,
                Ok(pg_query::protobuf::ObjectType::ObjectView) => ast::RelationKind::View,
                Ok(pg_query::protobuf::ObjectType::ObjectMatview) => {
                    ast::RelationKind::MaterializedView
                }
                Ok(pg_query::protobuf::ObjectType::ObjectSequence) => ast::RelationKind::Sequence,
                Ok(pg_query::protobuf::ObjectType::ObjectIndex) => ast::RelationKind::Index,
                other => {
                    return Err(ParseError::not_supported(format!(
                        "ALTER {} OWNER TO",
                        drop_object_type_name(
                            other.unwrap_or(pg_query::protobuf::ObjectType::Undefined)
                        )
                    )))
                }
            };
            return Ok(ast::Stmt::AlterTable(ast::AlterTable {
                name,
                body: Self::translate_change_owner(cmd, kind, alter.missing_ok)?,
            }));
        }
        if alter.objtype != pg_query::protobuf::ObjectType::ObjectTable as i32 {
            return Err(ParseError::not_supported(format!(
                "ALTER {}",
                drop_object_type_name(
                    pg_query::protobuf::ObjectType::try_from(alter.objtype)
                        .unwrap_or(pg_query::protobuf::ObjectType::Undefined)
                )
            )));
        }
        if alter.missing_ok {
            return Err(ParseError::not_supported("ALTER TABLE IF EXISTS"));
        }
        if cmd.missing_ok {
            return Err(ParseError::not_supported(format!(
                "ALTER TABLE {} IF [NOT] EXISTS",
                alter_subtype_name(subtype)
            )));
        }
        if cmd.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32 {
            let error = ParseError::not_supported(format!(
                "ALTER TABLE {} CASCADE",
                alter_subtype_name(subtype)
            ));
            return Err(if subtype == AlterTableType::AtDropColumn {
                error.with_hint("Drop the objects that depend on the column first, then drop the column without CASCADE.")
            } else {
                error
            });
        }

        let body = match subtype {
            AlterTableType::AtAddColumn => {
                let col_def = match &cmd.def {
                    Some(def_node) => match &def_node.node {
                        Some(Node::ColumnDef(cd)) => cd,
                        _ => {
                            return Err(ParseError::internal_error(
                                "ADD COLUMN: expected ColumnDef",
                            ));
                        }
                    },
                    None => {
                        return Err(ParseError::internal_error(
                            "ADD COLUMN: missing column definition",
                        ));
                    }
                };
                // check_for_column_name_collision of tablecmds.c.
                reject_system_column_name(&col_def.colname)?;
                validate_generated_columns(
                    cmd.def
                        .as_deref()
                        .map(std::slice::from_ref)
                        .unwrap_or_default(),
                    relation,
                    false,
                    &self.existing_generated_columns,
                )?;
                let col = self.translate_column_def(col_def)?;
                ast::AlterTableBody::AddColumn(col)
            }
            AlterTableType::AtDropColumn => ast::AlterTableBody::DropColumn(exact_name(&cmd.name)),
            AlterTableType::AtAlterColumnType => {
                // ALTER TABLE t ALTER COLUMN c TYPE new_type
                // Map to AlterColumn with the new column definition
                let col_def = match &cmd.def {
                    Some(def_node) => match &def_node.node {
                        Some(Node::ColumnDef(cd)) => cd,
                        _ => {
                            return Err(ParseError::internal_error(
                                "ALTER COLUMN TYPE: expected ColumnDef",
                            ));
                        }
                    },
                    None => {
                        return Err(ParseError::internal_error(
                            "ALTER COLUMN TYPE: missing column definition",
                        ));
                    }
                };
                if col_def.raw_default.is_some() {
                    return Err(ParseError::not_supported("ALTER COLUMN TYPE ... USING"));
                }
                self.translate_column_def(col_def)?;
                return Err(ParseError::not_supported(
                    "ALTER TABLE ... ALTER COLUMN ... TYPE",
                ));
            }
            AlterTableType::AtColumnDefault
            | AlterTableType::AtSetNotNull
            | AlterTableType::AtDropNotNull => ast::AlterTableBody::ChangeColumn {
                column: exact_name(&cmd.name),
                change: match subtype {
                    AlterTableType::AtColumnDefault => match cmd.def.as_deref() {
                        Some(default) => ast::ColumnChange::SetDefault(Box::new(
                            self.translate_default_expr(default)?,
                        )),
                        None => ast::ColumnChange::DropDefault,
                    },
                    AlterTableType::AtSetNotNull => ast::ColumnChange::SetNotNull,
                    _ => ast::ColumnChange::DropNotNull,
                },
            },
            AlterTableType::AtAddConstraint => {
                let Some(Node::Constraint(constraint)) =
                    cmd.def.as_ref().and_then(|def| def.node.as_ref())
                else {
                    return Err(ParseError::internal_error(
                        "ADD CONSTRAINT: expected Constraint",
                    ));
                };
                ast::AlterTableBody::AddConstraint(
                    self.translate_added_constraint(relation, constraint)?,
                )
            }
            AlterTableType::AtEnableRowSecurity => ast::AlterTableBody::EnableRowSecurity,
            AlterTableType::AtDisableRowSecurity => ast::AlterTableBody::DisableRowSecurity,
            AlterTableType::AtForceRowSecurity => {
                return Err(ParseError::not_supported(
                    "ALTER TABLE ... FORCE ROW LEVEL SECURITY",
                ));
            }
            AlterTableType::AtNoForceRowSecurity => {
                return Err(ParseError::not_supported(
                    "ALTER TABLE ... NO FORCE ROW LEVEL SECURITY",
                ));
            }
            _ => {
                let error = ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "ALTER TABLE {} is not supported",
                        alter_subtype_name(subtype)
                    ),
                );
                return Err(
                    if matches!(
                        subtype,
                        AlterTableType::AtSetStatistics
                            | AlterTableType::AtSetStorage
                            | AlterTableType::AtSetCompression
                            | AlterTableType::AtClusterOn
                            | AlterTableType::AtDropCluster
                    ) {
                        error.with_hint(
                            "Remove this statement; it does not change the results of queries.",
                        )
                    } else {
                        error
                    },
                );
            }
        };

        Ok(ast::Stmt::AlterTable(ast::AlterTable { name, body }))
    }

    /// Translates the constraint that `ALTER TABLE ... ADD CONSTRAINT` adds to
    /// the table `relation`. The translator supports only UNIQUE, FOREIGN KEY
    /// and CHECK constraints.
    fn translate_added_constraint(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        constraint: &pg_query::protobuf::Constraint,
    ) -> Result<ast::NamedTableConstraint, ParseError> {
        use pg_query::protobuf::ConstrType;

        let contype = ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined);
        if !matches!(
            contype,
            ConstrType::ConstrUnique | ConstrType::ConstrForeign | ConstrType::ConstrCheck
        ) {
            return Err(ParseError::not_supported(format!(
                "ALTER TABLE ADD {}",
                constr_type_name(contype)
            )));
        }
        reject_constraint_attributes(constraint)?;
        let mut foreign_key_columns = Vec::new();
        let (table_constraint, columns, label) = match contype {
            ConstrType::ConstrUnique => {
                let columns = extract_key_columns(&constraint.keys)?;
                (
                    Self::unique_constraint(&columns),
                    Some(columns.join("_")),
                    "key",
                )
            }
            ConstrType::ConstrForeign => {
                let fk = extract_foreign_key(constraint)?;
                foreign_key_columns = extract_key_columns(&constraint.fk_attrs)?;
                let named = self.pg_fk_to_table_constraint(&fk, &foreign_key_columns);
                (
                    named.constraint,
                    Some(foreign_key_columns.join("_")),
                    "fkey",
                )
            }
            ConstrType::ConstrCheck => {
                let raw_expr = constraint
                    .raw_expr
                    .as_ref()
                    .ok_or_else(|| ParseError::internal_error("CHECK missing expression"))?;
                let check = ast::TableConstraint::Check {
                    expr: Box::new(self.translate_expr(raw_expr)?),
                    source: None,
                };
                (check, check_constraint_column(constraint), "check")
            }
            other => unreachable!("ADD CONSTRAINT {other:?} was refused above"),
        };
        let name =
            self.added_constraint_name(relation, constraint, contype, columns.as_deref(), label)?;
        // A foreign key action cannot write to a generated column, as in
        // CREATE TABLE. PostgreSQL checks this after the name.
        if foreign_key_columns
            .iter()
            .any(|column| self.existing_generated_columns.contains(column))
        {
            reject_foreign_key_actions_on_generated_column(constraint)?;
        }
        if constraint.conname.is_empty() {
            self.chosen_constraint_names
                .borrow_mut()
                .push((constraint.location as usize, name.clone()));
        }
        Ok(ast::NamedTableConstraint {
            name: Some(exact_name(name)),
            constraint: table_constraint,
        })
    }

    /// Gives `names` the name of each PRIMARY KEY and UNIQUE constraint of the
    /// new table `relation`, which `create` creates. The engine names the index
    /// of the constraint after the constraint, so each of them needs a name
    /// here. If the statement gives a name, this is that name. If not, this is
    /// PostgreSQL's `<table>_pkey` or `<table>_<columns>_key`, with the first
    /// number that makes the name free.
    ///
    /// PostgreSQL makes the index of the primary key first and then the other
    /// indexes in the order of their constraints (transformIndexConstraints).
    /// UNIQUE constraints with the same columns share one index, so they get
    /// one name: the first name that the statement gives to one of them.
    /// Example: `a int UNIQUE CONSTRAINT foo UNIQUE` makes the index `foo`.
    /// As its ChooseRelationName does for a constraint, a default name differs
    /// from the relations and the constraints of the schema, from the table
    /// itself and from the indexes before it. PostgreSQL makes the CHECK and
    /// NOT NULL constraints of a new table before the indexes, and the foreign
    /// keys after them. So a default name also differs from the names that the
    /// statement gives to CHECK and NOT NULL constraints, and it can be the
    /// name that the statement gives to a foreign key. The PostgreSQL catalog
    /// refuses a name that the statement gives when the name is not free.
    // FIXME(pg-catalog): PostgreSQL chooses the name of an index with a lookup
    // in pg_class when it makes the index, after the sequences of the
    // statement. This function chooses the name before the statement runs,
    // because the engine names its index after the constraint, so it keeps
    // its own list of the relations that the statement makes. The name also
    // stays as chosen here: a prepared `CREATE TABLE t (a text UNIQUE)` fails
    // with 42P07 when another statement makes the relation `t_a_key` before
    // it runs, where PostgreSQL makes the index `t_a_key1`. A table that the
    // engine builds from the rows of pg_constraint would replace it.
    fn name_new_table_keys(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        create: &pg_query::protobuf::CreateStmt,
        names: &mut ConstraintNames,
    ) -> Result<(), ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::ConstrType;

        let contype_of = |constraint: &pg_query::protobuf::Constraint| {
            ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined)
        };
        let mut checks = std::collections::HashSet::new();
        // The relations that the statement makes before an index: the table,
        // the sequences of its identity columns and the indexes before it.
        let mut made = vec![bare_table_name(&relation.relname).to_string()];
        // Each index that the table gets: the constraints that it enforces,
        // and its key columns for a UNIQUE index. As PostgreSQL does, UNIQUE
        // constraints with the same columns share one index.
        let mut keys: Vec<(Vec<&pg_query::protobuf::Constraint>, Option<Vec<String>>)> = Vec::new();
        for elt in &create.table_elts {
            let (constraints, column): (Vec<&pg_query::protobuf::Constraint>, Option<&str>) =
                match &elt.node {
                    Some(Node::Constraint(constraint)) => (vec![constraint.as_ref()], None),
                    Some(Node::ColumnDef(column)) => (
                        column
                            .constraints
                            .iter()
                            .filter_map(|node| match &node.node {
                                Some(Node::Constraint(constraint)) => Some(constraint.as_ref()),
                                _ => None,
                            })
                            .collect(),
                        Some(column.colname.as_str()),
                    ),
                    _ => continue,
                };
            for constraint in constraints {
                match contype_of(constraint) {
                    ConstrType::ConstrCheck if !constraint.conname.is_empty() => {
                        checks.insert(constraint.conname.as_str());
                    }
                    // PostgreSQL makes the sequence of an identity column
                    // before the indexes of the table, so a default name
                    // differs from the name of that sequence.
                    ConstrType::ConstrIdentity => {
                        let name = constraint.options.iter().find_map(|option| {
                            let Some(Node::DefElem(elem)) = &option.node else {
                                return None;
                            };
                            let Some(Node::List(list)) = &elem.arg.as_ref()?.node else {
                                return None;
                            };
                            match &list.items.last()?.node {
                                Some(Node::String(part)) if elem.defname == "sequence_name" => {
                                    Some(part.sval.clone())
                                }
                                _ => None,
                            }
                        });
                        made.extend(name);
                    }
                    ConstrType::ConstrPrimary => keys.push((vec![constraint], None)),
                    ConstrType::ConstrUnique => {
                        let columns = match column {
                            Some(column) => vec![column.to_string()],
                            None => extract_key_columns(&constraint.keys)?,
                        };
                        match keys
                            .iter_mut()
                            .find(|(_, key)| key.as_ref() == Some(&columns))
                        {
                            Some((constraints, _)) => constraints.push(constraint),
                            None => keys.push((vec![constraint], Some(columns))),
                        }
                    }
                    _ => {}
                }
            }
        }
        keys.sort_by_key(|(_, columns)| columns.is_some());

        for (constraints, columns) in keys {
            // The index has the first name that the statement gives to one
            // of its constraints (transformIndexConstraints).
            let written = constraints
                .iter()
                .find(|constraint| !constraint.conname.is_empty());
            let name = match written {
                Some(constraint) => constraint.conname.clone(),
                None => {
                    let label = if columns.is_some() { "key" } else { "pkey" };
                    let columns = columns.map(|columns| columns.join("_"));
                    let name = self.default_constraint_name(
                        relation,
                        columns.as_deref(),
                        label,
                        |name, name_use| {
                            name_use.relation
                                || made.iter().any(|made| made == name)
                                || checks.contains(name)
                                || names.not_null.contains(name)
                        },
                    );
                    self.chosen_constraint_names
                        .borrow_mut()
                        .push((constraints[0].location as usize, name.clone()));
                    names.used.insert(name.clone());
                    name
                }
            };
            made.push(name.clone());
            for constraint in constraints {
                names.keys.insert(constraint.location, name.clone());
            }
        }
        Ok(())
    }

    /// The name of the FOREIGN KEY or CHECK constraint `constraint` of the new
    /// table `relation`. If the statement gives a name, this is that name. If
    /// not, this is PostgreSQL's `<table>_<columns>_<label>`, with the first
    /// number that makes the name differ from `used_names`, the names of the
    /// other constraints of the statement, and from the names of the
    /// constraints of the schema. PostgreSQL's ChooseConstraintName looks in
    /// pg_constraint only, so the name can be the name of a relation.
    /// PostgreSQL makes the NOT NULL constraints after the CHECK constraints
    /// and before the foreign keys. So the default name of a foreign key
    /// avoids `not_null_names`, the names that the statement gives to NOT NULL
    /// constraints, and the default name of a CHECK does not.
    fn new_table_constraint_name(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        constraint: &pg_query::protobuf::Constraint,
        columns: Option<String>,
        label: &str,
        used_names: &mut std::collections::HashSet<String>,
        not_null_names: &std::collections::HashSet<String>,
    ) -> String {
        if !constraint.conname.is_empty() {
            return constraint.conname.clone();
        }
        let name = self.default_constraint_name(relation, columns.as_deref(), label, |name, _| {
            (label == "fkey" && not_null_names.contains(name))
                || !used_names.insert(name.to_string())
        });
        self.chosen_constraint_names
            .borrow_mut()
            .push((constraint.location as usize, name.clone()));
        name
    }

    /// The name of a CHECK constraint of CREATE TABLE. An unnamed CHECK avoids only the
    /// earlier CHECK names and the schema's constraint names (AddRelationNewConstraints of
    /// heap.c), so a later constraint with the same name fails. `names` gets the name.
    fn new_check_name(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        constraint: &pg_query::protobuf::Constraint,
        names: &mut ConstraintNames,
    ) -> String {
        let name = self.new_table_constraint_name(
            relation,
            constraint,
            check_constraint_column(constraint),
            "check",
            &mut names.checks,
            &names.not_null,
        );
        names.checks.insert(name.clone());
        names.used.insert(name.clone());
        name
    }

    /// The engine's UNIQUE table constraint on `columns`.
    fn unique_constraint(columns: &[String]) -> ast::TableConstraint {
        ast::TableConstraint::Unique {
            columns: columns
                .iter()
                .map(|column| ast::SortedColumn {
                    expr: Box::new(ast::Expr::Id(exact_name(column.as_str()))),
                    order: None,
                    nulls: None,
                })
                .collect(),
            conflict_clause: None,
        }
    }

    /// The name of the constraint of type `contype` that ALTER TABLE ADD
    /// CONSTRAINT adds to the table `relation`. If the statement gives a name,
    /// this is that name. If not, this is PostgreSQL's
    /// `<table>_<columns>_<label>`, with the first number that makes the name
    /// free in the schema. A UNIQUE constraint gives its name to its index, so
    /// the name must not be the name of a relation either.
    fn added_constraint_name(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        constraint: &pg_query::protobuf::Constraint,
        contype: pg_query::protobuf::ConstrType,
        columns: Option<&str>,
        label: &str,
    ) -> Result<String, ParseError> {
        use pg_query::protobuf::ConstrType;

        if constraint.conname.is_empty() {
            let is_index = contype == ConstrType::ConstrUnique;
            return Ok(
                self.default_constraint_name(relation, columns, label, |_, name_use| {
                    is_index && name_use.relation
                }),
            );
        }
        let name = &constraint.conname;
        // PostgreSQL checks the name of a foreign key before its parent table.
        // It checks the name of a UNIQUE or CHECK constraint after the columns
        // and the expression. So for these constraints, the PostgreSQL catalog
        // checks the name when the engine adds the constraint.
        if contype == ConstrType::ConstrForeign && self.name_use(relation, name).constraint_of_table
        {
            let table = bare_table_name(&relation.relname);
            return Err(ParseError::sqlstate(
                ERRCODE_DUPLICATE_OBJECT,
                format!("constraint \"{name}\" for relation \"{table}\" already exists"),
            ));
        }
        Ok(name.clone())
    }

    /// PostgreSQL's default name `<table>_<columns>_<label>` of a constraint
    /// of the table `relation`, with the first number for which no constraint
    /// of the schema has the name and `is_taken` returns false. `is_taken`
    /// gets each name with what the schema uses the name for.
    fn default_constraint_name(
        &self,
        relation: &pg_query::protobuf::RangeVar,
        columns: Option<&str>,
        label: &str,
        mut is_taken: impl FnMut(&str, NameUse) -> bool,
    ) -> String {
        let table = bare_table_name(&relation.relname);
        available_object_name(table, columns, label, |name| {
            let name_use = self.name_use(relation, name);
            Ok::<_, std::convert::Infallible>(name_use.constraint || is_taken(name, name_use))
        })
        .unwrap_or_else(|never| match never {})
    }

    /// What the schema of the table `relation` uses `name` for. Nothing when
    /// the translator knows nothing about the schema.
    fn name_use(&self, relation: &pg_query::protobuf::RangeVar, name: &str) -> NameUse {
        let schema = (!relation.schemaname.is_empty()).then_some(relation.schemaname.as_str());
        self.constraint_name_use
            .as_ref()
            .map_or_else(NameUse::default, |name_use| {
                name_use(schema, &relation.relname, name)
            })
    }

    /// Translates the `OWNER TO` subcommand of `ALTER TABLE`, `ALTER VIEW`,
    /// `ALTER MATERIALIZED VIEW`, `ALTER SEQUENCE` and `ALTER INDEX`.
    fn translate_change_owner(
        cmd: &pg_query::protobuf::AlterTableCmd,
        kind: ast::RelationKind,
        if_exists: bool,
    ) -> Result<ast::AlterTableBody, ParseError> {
        use pg_query::protobuf::RoleSpecType;

        let Some(new_owner) = &cmd.newowner else {
            return Err(ParseError::internal_error("OWNER TO: missing role"));
        };
        let role = match RoleSpecType::try_from(new_owner.roletype) {
            Ok(RoleSpecType::RolespecCstring) => ast::RoleSpec::Name(new_owner.rolename.clone()),
            Ok(RoleSpecType::RolespecCurrentRole | RoleSpecType::RolespecCurrentUser) => {
                ast::RoleSpec::CurrentRole
            }
            Ok(RoleSpecType::RolespecSessionUser) => ast::RoleSpec::SessionUser,
            _ => {
                return Err(ParseError::sqlstate(
                    ERRCODE_UNDEFINED_OBJECT,
                    "role \"public\" does not exist",
                ))
            }
        };
        Ok(ast::AlterTableBody::OwnerTo {
            kind,
            role,
            if_exists,
        })
    }

    fn translate_rename_stmt(
        &self,
        rename: &pg_query::protobuf::RenameStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::ObjectType;

        let rename_type = ObjectType::try_from(rename.rename_type)
            .map_err(|_| ParseError::internal_error("RENAME: invalid type"))?;
        if !matches!(
            rename_type,
            ObjectType::ObjectTable | ObjectType::ObjectColumn
        ) {
            // FIXME(pg-dependencies): stored tables name a user type by schema and name, so
            // a rename would break them. pg_depend, or stored oids, replace this.
            return Err(ParseError::not_supported(renamed_object_name(rename_type)));
        }

        let relation = rename
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("RENAME missing relation"))?;
        let name = self.qualified_name_from_range_var(relation)?;

        if rename.missing_ok {
            return Err(ParseError::not_supported("ALTER ... IF EXISTS ... RENAME"));
        }
        if rename_type == ObjectType::ObjectColumn
            && rename.relation_type != ObjectType::ObjectTable as i32
        {
            return Err(ParseError::not_supported(format!(
                "ALTER {} ... RENAME COLUMN",
                drop_object_type_name(
                    ObjectType::try_from(rename.relation_type).unwrap_or(ObjectType::Undefined)
                )
            )));
        }

        match rename_type {
            ObjectType::ObjectTable => {
                let new_name = exact_name(&rename.newname);
                Ok(ast::Stmt::AlterTable(ast::AlterTable {
                    name,
                    body: ast::AlterTableBody::RenameTo(new_name),
                }))
            }
            ObjectType::ObjectColumn => {
                let old = exact_name(&rename.subname);
                let new = exact_name(&rename.newname);
                Ok(ast::Stmt::AlterTable(ast::AlterTable {
                    name,
                    body: ast::AlterTableBody::RenameColumn { old, new },
                }))
            }
            _ => unreachable!("only tables and columns reach here"),
        }
    }

    /// Translate a PG ColumnDef to a Turso ColumnDefinition AST node.
    fn translate_column_def(
        &self,
        col_def: &pg_query::protobuf::ColumnDef,
    ) -> Result<ast::ColumnDefinition, ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::ConstrType;

        let col_name = exact_name(&col_def.colname);

        let (col_type, serial_type) = self.translate_column_type(col_def)?;
        if let Some(serial_type) = serial_type {
            let serial_name = col_def
                .type_name
                .as_ref()
                .and_then(|type_name| type_name.names.first())
                .and_then(string_value)
                .unwrap_or("serial");
            return Err(
                ParseError::not_supported(format!("{serial_name} in ALTER TABLE")).with_hint(format!(
                    "Create a sequence, add the column as {} NOT NULL DEFAULT nextval('seq'), then run ALTER SEQUENCE ... OWNED BY.",
                    serial_type.name()
                )),
            );
        }

        let mut constraints = Vec::new();
        constraints.extend(column_collation(col_def)?);
        let mut not_null_conname: Option<&str> = None;
        let mut has_not_null = false;
        for constraint_node in &col_def.constraints {
            let Some(Node::Constraint(constraint)) = &constraint_node.node else {
                return Err(ParseError::internal_error(
                    "unexpected column constraint node",
                ));
            };
            reject_constraint_attributes(constraint)?;
            let contype = ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined);
            let constraint_ast = match contype {
                ConstrType::ConstrNotnull => {
                    record_not_null_name(&mut not_null_conname, constraint)?;
                    // A column has one NOT NULL constraint.
                    let first = !has_not_null;
                    has_not_null = true;
                    first.then_some(ast::ColumnConstraint::NotNull {
                        nullable: false,
                        conflict_clause: None,
                    })
                }
                ConstrType::ConstrDefault => {
                    let raw_expr = constraint
                        .raw_expr
                        .as_ref()
                        .ok_or_else(|| ParseError::internal_error("DEFAULT missing expression"))?;
                    Some(ast::ColumnConstraint::Default(Box::new(
                        self.translate_default_expr(raw_expr)?,
                    )))
                }
                ConstrType::ConstrGenerated => {
                    Some(self.translate_generated_constraint(constraint)?.constraint)
                }
                ConstrType::ConstrNull
                | ConstrType::ConstrAttrNotDeferrable
                | ConstrType::ConstrAttrImmediate => None,
                other => {
                    let error = ParseError::not_supported(format!(
                        "column constraint {} in ALTER TABLE",
                        constr_type_name(other)
                    ));
                    return Err(if other == ConstrType::ConstrUnique {
                        error.with_hint("Add the column, then run CREATE UNIQUE INDEX on it.")
                    } else {
                        error
                    });
                }
            };
            if let Some(c) = constraint_ast {
                constraints.push(ast::NamedColumnConstraint {
                    name: None,
                    constraint: c,
                });
            }
        }
        // The PostgreSQL catalog reads the name of the NOT NULL constraint
        // from the definition.
        for constraint in &mut constraints {
            if matches!(constraint.constraint, ast::ColumnConstraint::NotNull { .. }) {
                constraint.name = not_null_conname.map(exact_name);
            }
        }

        Ok(ast::ColumnDefinition {
            col_name,
            col_type: Some(col_type),
            constraints,
        })
    }

    /// Translates the expression of a DEFAULT. A column, a subquery, a parameter and a window
    /// function fail with the errors that parse_expr.c and parse_agg.c give for
    /// EXPR_KIND_COLUMN_DEFAULT.
    fn translate_default_expr(
        &self,
        expr: &pg_query::protobuf::Node,
    ) -> Result<ast::Expr, ParseError> {
        crate::type_stmt::refuse_outside_query(&mut expr.clone(), "DEFAULT expression", |_| {
            Some(crate::type_stmt::column_in_default())
        })?;
        self.translate_expr(expr)
    }

    fn translate_create_index(
        &self,
        idx: &pg_query::protobuf::IndexStmt,
    ) -> Result<ast::Stmt, ParseError> {
        let relation = idx
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE INDEX missing table name"))?;
        let tbl_name = exact_name(&relation.relname);

        if !idx.access_method.is_empty() && !idx.access_method.eq_ignore_ascii_case("btree") {
            let error =
                ParseError::not_supported(format!("CREATE INDEX ... USING {}", idx.access_method));
            return Err(if ["hash", "brin"].contains(&idx.access_method.as_str()) {
                error.with_hint("Remove the USING clause to create a B-tree index.")
            } else {
                error
            });
        }
        if !idx.index_including_params.is_empty() {
            return Err(ParseError::not_supported("CREATE INDEX ... INCLUDE").with_hint("Remove the INCLUDE clause. On an index that is not UNIQUE you can instead add the columns to the end of the index key."));
        }
        if idx.nulls_not_distinct {
            return Err(ParseError::not_supported("NULLS NOT DISTINCT"));
        }
        reject_table_storage_clauses(&idx.options, &idx.table_space, "")?;
        if !relation.catalogname.is_empty() {
            return Err(ParseError::not_supported("a cross-database reference"));
        }
        // SQLite names the database on the index, not on the table, and
        // looks the table up there.
        let idx_name = if relation.schemaname.is_empty() {
            ast::QualifiedName::single(exact_name(&idx.idxname))
        } else {
            ast::QualifiedName::fullname(
                exact_name(schema_qualifier(&relation.schemaname)?),
                exact_name(&idx.idxname),
            )
        };

        let (columns, where_clause) = self.translate_index_parts(idx)?;

        Ok(ast::Stmt::CreateIndex {
            unique: idx.unique,
            if_not_exists: idx.if_not_exists,
            idx_name,
            tbl_name,
            using: None,
            columns,
            with_clause: vec![],
            where_clause,
        })
    }

    fn translate_index_parts(
        &self,
        idx: &pg_query::protobuf::IndexStmt,
    ) -> Result<(Vec<ast::SortedColumn>, Option<Box<ast::Expr>>), ParseError> {
        use pg_query::protobuf::node::Node;

        let mut columns = Vec::new();
        for param_node in &idx.index_params {
            let Some(Node::IndexElem(elem)) = &param_node.node else {
                return Err(ParseError::internal_error(
                    "CREATE INDEX: unexpected index element",
                ));
            };
            reject_index_elem_clauses(elem, "CREATE INDEX")?;
            let expr = if !elem.name.is_empty() {
                ast::Expr::Id(exact_name(&elem.name))
            } else if let Some(ref expr_node) = elem.expr {
                reject_string_constant_index_key(expr_node)?;
                self.translate_expr(expr_node)?
            } else {
                return Err(ParseError::internal_error(
                    "CREATE INDEX: index element has no name or expression",
                ));
            };
            // `s COLLATE "C"` is the key `s` in the order of "C".
            let expr = match elem.collation.as_slice() {
                [] => Box::new(expr),
                names => Box::new(ast::Expr::Collate(Box::new(expr), collation_name(names)?)),
            };

            let order = match pg_query::protobuf::SortByDir::try_from(elem.ordering) {
                Ok(pg_query::protobuf::SortByDir::SortbyAsc) => Some(ast::SortOrder::Asc),
                Ok(pg_query::protobuf::SortByDir::SortbyDesc) => Some(ast::SortOrder::Desc),
                _ => None,
            };

            let nulls = Self::translate_nulls_order(elem.nulls_ordering, order);
            columns.push(ast::SortedColumn { expr, order, nulls });
        }

        let where_clause = if let Some(ref wc) = idx.where_clause {
            Some(Box::new(self.translate_expr(wc)?))
        } else {
            None
        };

        Ok((columns, where_clause))
    }

    fn translate_drop(&self, drop: &pg_query::protobuf::DropStmt) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::ObjectType;

        let remove_type = ObjectType::try_from(drop.remove_type)
            .map_err(|_| ParseError::internal_error("Invalid object type in DROP"))?;
        if remove_type == ObjectType::ObjectPolicy {
            return translate_drop_policy(drop);
        }
        if matches!(
            remove_type,
            ObjectType::ObjectFunction | ObjectType::ObjectProcedure | ObjectType::ObjectRoutine
        ) {
            return Err(ParseError::not_supported(format!(
                "DROP {}",
                drop_object_type_name(remove_type)
            )));
        }

        if matches!(
            remove_type,
            ObjectType::ObjectType | ObjectType::ObjectDomain
        ) {
            return Err(ParseError::internal_error(
                "the frontend runs DROP TYPE and DROP DOMAIN itself",
            ));
        }

        if drop.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32 {
            return Err(ParseError::not_supported(format!(
                "DROP {} ... CASCADE",
                drop_object_type_name(remove_type)
            )));
        }
        if drop.objects.len() > 1 {
            return Err(ParseError::not_supported(format!(
                "DROP {} of several objects",
                drop_object_type_name(remove_type)
            ))
            .with_hint("Run one DROP statement per object."));
        }
        let obj_node = drop
            .objects
            .first()
            .ok_or_else(|| ParseError::internal_error("DROP missing object name"))?;

        let qualified_name = match &obj_node.node {
            Some(Node::List(list)) => {
                let names = extract_key_columns(&list.items)?;
                match names.as_slice() {
                    [] => return Err(ParseError::internal_error("DROP: empty name list")),
                    [name] => ast::QualifiedName::single(exact_name(name.clone())),
                    [schema, name] => ast::QualifiedName::fullname(
                        exact_name(schema_qualifier(schema)?),
                        exact_name(name.clone()),
                    ),
                    _ => return Err(ParseError::not_supported("a cross-database reference")),
                }
            }
            Some(Node::String(s)) => ast::QualifiedName::single(exact_name(s.sval.clone())),
            _ => {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "DROP: unexpected object format",
                ));
            }
        };

        match remove_type {
            ObjectType::ObjectTable => Ok(ast::Stmt::DropTable {
                if_exists: drop.missing_ok,
                tbl_name: qualified_name,
            }),
            ObjectType::ObjectIndex => Ok(ast::Stmt::DropIndex {
                if_exists: drop.missing_ok,
                idx_name: qualified_name,
            }),
            ObjectType::ObjectView | ObjectType::ObjectMatview => Ok(ast::Stmt::DropView {
                if_exists: drop.missing_ok,
                view_name: qualified_name,
            }),
            ObjectType::ObjectSequence => Ok(ast::Stmt::DropSequence {
                if_exists: drop.missing_ok,
                seq_name: qualified_name,
            }),
            _ => Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "DROP {} is not supported",
                    drop_object_type_name(remove_type)
                ),
            )),
        }
    }

    fn translate_truncate(
        &self,
        truncate: &pg_query::protobuf::TruncateStmt,
    ) -> Result<ast::Stmt, ParseError> {
        check_truncate_options(truncate)?;
        // The frontend runs a TRUNCATE of several tables as one TRUNCATE for
        // each (try_extract_truncate), but the dialect's parse hook, which
        // core's prepare calls, translates the statement as written.
        if truncate.relations.len() > 1 {
            return Err(ParseError::not_supported("TRUNCATE of several tables"));
        }
        let relation = truncate
            .relations
            .first()
            .and_then(|n| match &n.node {
                Some(pg_query::protobuf::node::Node::RangeVar(rv)) => Some(rv),
                _ => None,
            })
            .ok_or_else(|| ParseError::internal_error("TRUNCATE: missing table name"))?;
        let tbl_name = self.qualified_name_from_range_var(relation)?;
        Ok(ast::Stmt::Delete {
            with: None,
            tbl_name,
            indexed: None,
            where_clause: None,
            returning: vec![],
            truncate: true,
        })
    }

    fn translate_create_view(&self) -> Result<ast::Stmt, ParseError> {
        Err(ParseError::not_supported("CREATE VIEW")
            .with_hint("Write the query out where you would use the view."))
    }

    /// Translates CREATE TABLE AS, and refuses CREATE MATERIALIZED VIEW (same parse node).
    fn translate_create_table_as(
        &self,
        ctas: &pg_query::protobuf::CreateTableAsStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::ObjectType;

        let objtype = ObjectType::try_from(ctas.objtype)
            .map_err(|_| ParseError::internal_error("CREATE TABLE AS: invalid object type"))?;
        match objtype {
            ObjectType::ObjectTable => {}
            ObjectType::ObjectMatview => {
                // FIXME(pg-matview): core keeps a materialized view up to date on each write.
                // PostgreSQL fills it only at CREATE and REFRESH. A relkind 'm' relation replaces this.
                return Err(ParseError::not_supported("CREATE MATERIALIZED VIEW"));
            }
            _ => {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "CREATE TABLE AS: unsupported object type",
                ));
            }
        }

        let into_clause = ctas
            .into
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE TABLE AS: missing INTO clause"))?;

        let query_node = ctas
            .query
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE TABLE AS: missing query"))?;
        let select_stmt = match &query_node.node {
            Some(pg_query::protobuf::node::Node::SelectStmt(s)) => s,
            _ => {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "CREATE TABLE AS: expected SELECT statement",
                ));
            }
        };
        self.translate_ctas_table(into_clause, select_stmt, ctas.if_not_exists)
    }

    /// Translate CREATE TABLE AS / SELECT INTO into Turso's
    /// `CREATE TABLE ... AS SELECT`. The new table's schema is derived from
    fn translate_ctas_table(
        &self,
        into_clause: &pg_query::protobuf::IntoClause,
        select_stmt: &pg_query::protobuf::SelectStmt,
        if_not_exists: bool,
    ) -> Result<ast::Stmt, ParseError> {
        let relation = into_clause
            .rel
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE TABLE AS: missing table name"))?;
        let tbl_name = self.qualified_name_from_range_var(relation)?;
        reject_into_clause(into_clause, relation, "CREATE TABLE AS")?;

        // The engine names the new table's columns after the SELECT's output
        // columns and has no way to override them, so reject an explicit
        // column list rather than silently misname columns.
        if !into_clause.col_names.is_empty() {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "CREATE TABLE AS: explicit column list is not supported",
            ));
        }

        let mut select = self.translate_select(select_stmt)?;

        // WITH NO DATA: create the table from the SELECT's shape without
        // copying rows. LIMIT 0 keeps schema derivation intact while
        // guaranteeing an empty result. It replaces the query's own LIMIT and
        // OFFSET, but a $N in them is still a parameter of the statement, as
        // in PostgreSQL. So each of them that holds a $N goes into a CASE
        // branch of the new LIMIT that never runs, cast to bigint as
        // PostgreSQL does with a LIMIT or OFFSET. The engine evaluates a
        // subquery there even in a branch that never runs, so one with a
        // subquery gives only its $N to the CASE, and one without a $N is
        // dropped.
        if into_clause.skip_data {
            let zero = || Box::new(ast::Expr::Literal(ast::Literal::Numeric("0".into())));
            // The numbers of the $N in `node`, and whether it has a subquery.
            let parameters = |node: &Option<Box<pg_query::protobuf::Node>>| {
                let nodes = node
                    .as_ref()
                    .and_then(|node| node.node.as_ref())
                    .map(|node| node.nodes())
                    .unwrap_or_default();
                let subquery = nodes
                    .iter()
                    .any(|(node, ..)| matches!(node, NodeRef::SubLink(_)));
                let numbers: Vec<std::num::NonZeroU32> = nodes
                    .iter()
                    .filter_map(|(node, ..)| match node {
                        NodeRef::ParamRef(param) => u32::try_from(param.number).ok(),
                        _ => None,
                    })
                    .filter_map(std::num::NonZeroU32::new)
                    .collect();
                (numbers, subquery)
            };
            let (count, offset) = match select.limit.take() {
                Some(limit) => (Some(limit.expr), limit.offset),
                None => (None, None),
            };
            let mut branches: Vec<Box<ast::Expr>> = Vec::new();
            for (expr, node) in [
                (count, &select_stmt.limit_count),
                (offset, &select_stmt.limit_offset),
            ] {
                let (numbers, subquery) = parameters(node);
                match expr {
                    Some(expr) if !numbers.is_empty() && !subquery => {
                        branches.push(Box::new(ast::Expr::Cast {
                            expr,
                            type_name: Some(ast::Type {
                                namespace: Some("pg_catalog".to_string()),
                                name: "int8".to_string(),
                                size: None,
                                array_dimensions: 0,
                            }),
                        }))
                    }
                    _ => branches.extend(numbers.into_iter().map(|number| {
                        Box::new(ast::Expr::Parameter(ast::Parameter::indexed(number)))
                    })),
                }
            }
            let when_then_pairs: Vec<_> = branches
                .into_iter()
                .map(|then| (Box::new(ast::Expr::Literal(ast::Literal::False)), then))
                .collect();
            let expr = if when_then_pairs.is_empty() {
                zero()
            } else {
                Box::new(ast::Expr::Case {
                    base: None,
                    when_then_pairs,
                    else_expr: Some(zero()),
                })
            };
            select.limit = Some(ast::Limit { expr, offset: None });
        }

        Ok(ast::Stmt::CreateTable {
            temporary: false,
            if_not_exists,
            tbl_name,
            body: ast::CreateTableBody::AsSelect(select),
        })
    }

    /// Translate top-level `SELECT ... INTO table FROM ...`, which PG parses
    /// as a SelectStmt carrying an IntoClause and treats as CREATE TABLE AS.
    fn translate_select_into(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::Stmt, ParseError> {
        let into_clause = select
            .into_clause
            .as_ref()
            .expect("caller checked into_clause");
        let mut inner = select.clone();
        inner.into_clause = None;
        self.translate_ctas_table(into_clause, &inner, false)
    }

    fn translate_insert(
        &self,
        insert: &pg_query::protobuf::InsertStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::node::Node;

        // Extract table name
        let relation = insert
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("INSERT missing target table"))?;
        let tbl_name = self.qualified_name_from_range_var(relation)?;

        // Extract column names (empty means "all columns" in positional INSERT)
        let columns: Vec<ast::Name> = insert
            .cols
            .iter()
            .map(|col_node| match &col_node.node {
                Some(Node::ResTarget(res_target)) if res_target.indirection.is_empty() => {
                    reject_row_id_name(&res_target.name)?;
                    Ok(exact_name(&res_target.name))
                }
                Some(Node::ResTarget(_)) => Err(ParseError::not_supported(
                    "INSERT into an array element or composite field",
                )),
                _ => Err(ParseError::internal_error(
                    "INSERT: unexpected column list item",
                )),
            })
            .collect::<Result<_, _>>()?;
        reject_duplicate_columns(
            columns.iter().map(|c| c.as_str()),
            "INSERT",
            ERRCODE_DUPLICATE_COLUMN,
        )?;
        let overriding_system_value = match pg_query::protobuf::OverridingKind::try_from(
            insert.r#override,
        ) {
            Ok(pg_query::protobuf::OverridingKind::OverridingUserValue) => {
                return Err(ParseError::not_supported(
                        "INSERT ... OVERRIDING USER VALUE",
                    ).with_hint("List the table's columns without the identity column, and leave out its value: INSERT INTO t (col, ...) VALUES (...)."));
            }
            Ok(pg_query::protobuf::OverridingKind::OverridingSystemValue) => true,
            _ => false,
        };
        let has_explicit_columns = !columns.is_empty();

        // Translate ON CONFLICT clause (upsert)
        let upsert = self.translate_on_conflict(&insert.on_conflict_clause)?;

        let Some(select_stmt_node) = insert.select_stmt.as_ref() else {
            if upsert.is_some() {
                return Err(ParseError::not_supported(
                    "ON CONFLICT on INSERT ... DEFAULT VALUES",
                ));
            }
            return Ok(ast::Stmt::Insert {
                overriding_system_value,
                default_columns: vec![],
                with: self.translate_with_clause(&insert.with_clause)?,
                or_conflict: None,
                tbl_name,
                columns,
                body: ast::InsertBody::DefaultValues,
                returning: self.translate_returning(
                    insert.returning_clause.as_ref(),
                    relation,
                    &[],
                )?,
            });
        };

        let select_stmt = match &select_stmt_node.node {
            Some(Node::SelectStmt(select)) => select,
            _ => {
                return Err(ParseError::internal_error(
                    "INSERT body is not a SelectStmt",
                ));
            }
        };

        let mut default_columns = Vec::new();
        let (body, columns) = if !select_stmt.values_lists.is_empty() {
            if !select_stmt.sort_clause.is_empty()
                || select_stmt.limit_count.is_some()
                || select_stmt.limit_offset.is_some()
                || !select_stmt.locking_clause.is_empty()
            {
                return Err(ParseError::not_supported(
                    "ORDER BY, LIMIT or OFFSET on INSERT ... VALUES",
                )
                .with_hint(
                    "Write INSERT ... SELECT * FROM (VALUES ...) AS v ORDER BY ... LIMIT n.",
                ));
            }
            // VALUES clause — compute which columns are DEFAULT in ALL rows.
            let (rows, default_mask) =
                self.translate_values(&select_stmt.values_lists, columns.len())?;
            // Strip columns that use DEFAULT in every row. The INSERT still
            // needs the INSERT privilege on them, as in PostgreSQL.
            let mut filtered_columns: Vec<ast::Name> = Vec::new();
            for (i, column) in columns.into_iter().enumerate() {
                if default_mask.get(i).copied().unwrap_or(false) {
                    default_columns.push(column);
                } else {
                    filtered_columns.push(column);
                }
            }
            // If ALL named columns are DEFAULT, use DEFAULT VALUES.
            // But only when the INSERT had explicit column names — an empty
            // column list means "all columns" (positional VALUES), not defaults.
            if filtered_columns.is_empty() && has_explicit_columns {
                if select_stmt.values_lists.len() > 1 {
                    return Err(ParseError::not_supported(
                        "INSERT of several rows whose values are all DEFAULT",
                    )
                    .with_hint("Run one INSERT ... DEFAULT VALUES per row."));
                }
                if upsert.is_some() {
                    return Err(ParseError::not_supported(
                        "ON CONFLICT on an INSERT whose values are all DEFAULT",
                    ));
                }
                (ast::InsertBody::DefaultValues, filtered_columns)
            } else {
                let select = ast::Select {
                    with: self.translate_with_clause(&select_stmt.with_clause)?,
                    body: ast::SelectBody {
                        select: ast::OneSelect::Values(rows),
                        compounds: vec![],
                    },
                    order_by: vec![],
                    limit: None,
                };
                (ast::InsertBody::Select(select, upsert), filtered_columns)
            }
        } else if is_set_operation(select_stmt) || !select_stmt.distinct_clause.is_empty() {
            // PostgreSQL's transformInsertStmt types the source like a SELECT of its own and
            // then casts each output column to its target column. A subquery in FROM gives the
            // set operation or DISTINCT its column types first, so `SELECT 1.4 UNION SELECT 1.2`
            // and `SELECT DISTINCT x FROM (VALUES (1.4), (1.2)) v(x)` insert two rows into an
            // int4 column, as in PostgreSQL.
            let select = ast::Select {
                with: None,
                body: ast::SelectBody {
                    select: ast::OneSelect::Select {
                        distinctness: None,
                        columns: vec![ast::ResultColumn::Star],
                        from: Some(ast::FromClause {
                            select: Box::new(ast::SelectTable::Select {
                                select: self.translate_select(select_stmt)?,
                                alias: None,
                                lateral: false,
                                set_operation_input: false,
                            }),
                            joins: vec![],
                        }),
                        where_clause: None,
                        group_by: None,
                        window_clause: vec![],
                    },
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            };
            (ast::InsertBody::Select(select, upsert), columns)
        } else {
            // INSERT ... SELECT
            let select = self.translate_select(select_stmt)?;
            (ast::InsertBody::Select(select, upsert), columns)
        };

        let returning =
            self.translate_returning(insert.returning_clause.as_ref(), relation, &[])?;
        let with = self.translate_with_clause(&insert.with_clause)?;

        Ok(ast::Stmt::Insert {
            overriding_system_value,
            default_columns,
            with,
            or_conflict: None,
            tbl_name,
            columns,
            body,
            returning,
        })
    }

    /// Translate VALUES lists, returning both the translated rows and a bitmask of
    /// which column positions contain DEFAULT in every row. These positions are left out of
    /// the rows, and should be stripped from the INSERT column list too — omitting the column
    /// achieves the same effect. When a row does not have `column_list_len` values, nothing is
    /// left out: `INSERT INTO t (a) VALUES (1, DEFAULT)` has too many values.
    // The Box<Expr> is required by ast::OneSelect::Values(Vec<Vec<Box<Expr>>>)
    #[allow(clippy::vec_box, clippy::type_complexity)]
    fn translate_values(
        &self,
        values_lists: &[pg_query::protobuf::Node],
        column_list_len: usize,
    ) -> Result<(Vec<Vec<Box<ast::Expr>>>, Vec<bool>), ParseError> {
        use pg_query::protobuf::node::Node;

        let mut expected_len: Option<usize> = None;
        // First pass: compute the default mask across ALL rows.
        // A column is "all defaults" only if every row has DEFAULT for that position.
        let mut default_mask: Vec<bool> = Vec::new();
        for (row_idx, row_node) in values_lists.iter().enumerate() {
            if let Some(Node::List(list)) = &row_node.node {
                if let Some(expected_len) = expected_len {
                    if list.items.len() != expected_len {
                        return Err(ParseError::syntax_error(
                            "VALUES lists must all be the same length",
                        ));
                    }
                } else {
                    expected_len = Some(list.items.len());
                }

                if row_idx == 0 {
                    default_mask = list
                        .items
                        .iter()
                        .map(|item| matches!(&item.node, Some(Node::SetToDefault(_))))
                        .collect();
                } else {
                    for (i, item) in list.items.iter().enumerate() {
                        if let Some(mask) = default_mask.get_mut(i) {
                            if !matches!(&item.node, Some(Node::SetToDefault(_))) {
                                *mask = false;
                            }
                        }
                    }
                }
            }
        }

        if expected_len != Some(column_list_len) {
            default_mask.clear();
        }

        // Second pass: translate values, filtering out all-default columns.
        // Columns with DEFAULT in only some rows emit NULL (via translate_expr).
        let mut rows = Vec::new();
        for row_node in values_lists.iter() {
            match &row_node.node {
                Some(Node::List(list)) => {
                    let row: Vec<Box<ast::Expr>> = list
                        .items
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !default_mask.get(*i).copied().unwrap_or(false))
                        .map(|(_, item)| {
                            refuse_star_to_expand(item, "a VALUES row")?;
                            Ok(Box::new(self.translate_expr(item)?))
                        })
                        .collect::<Result<Vec<_>, ParseError>>()?;
                    rows.push(row);
                }
                _ => {
                    return Err(ParseError::internal_error("Expected list in VALUES clause"));
                }
            }
        }

        Ok((rows, default_mask))
    }

    fn translate_update(
        &self,
        update: &pg_query::protobuf::UpdateStmt,
    ) -> Result<ast::Stmt, ParseError> {
        use pg_query::protobuf::node::Node;

        // Extract table name
        let relation = update
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("UPDATE missing target table"))?;
        let tbl_name = self.qualified_name_from_range_var(relation)?;

        // Extract SET assignments from target_list
        // Each ResTarget has name (column) and val (expression)
        let mut sets = Vec::new();
        for target_node in &update.target_list {
            match &target_node.node {
                Some(Node::ResTarget(res_target)) => {
                    if !res_target.indirection.is_empty() {
                        return Err(ParseError::not_supported(
                            "UPDATE of an array element or composite field",
                        ));
                    }
                    let val = res_target.val.as_ref().ok_or_else(|| {
                        ParseError::internal_error("SET assignment missing value")
                    })?;
                    self.push_set(&mut sets, exact_name(&res_target.name), val)?;
                }
                _ => {
                    return Err(ParseError::internal_error(
                        "Unexpected node in UPDATE SET clause",
                    ));
                }
            }
        }

        reject_duplicate_columns(
            sets.iter()
                .flat_map(|s| s.col_names.iter().map(|n| n.as_str())),
            "UPDATE",
            ERRCODE_SYNTAX_ERROR,
        )?;

        // Translate WHERE clause
        let where_clause = if let Some(where_node) = &update.where_clause {
            Some(Box::new(self.translate_expr(where_node)?))
        } else {
            None
        };

        // Translate FROM clause (PG extension: UPDATE ... FROM ...)
        let from = if !update.from_clause.is_empty() {
            if let Some(error) = lateral_reference_to_update_target(&update.from_clause, relation) {
                return Err(error);
            }
            Some(self.translate_from_items(&update.from_clause)?)
        } else {
            None
        };

        if !update.from_clause.is_empty()
            && update
                .returning_clause
                .as_ref()
                .is_some_and(|clause| clause.exprs.iter().any(is_bare_star))
        {
            return Err(ParseError::not_supported("RETURNING * on UPDATE ... FROM").with_hint("Use RETURNING t.*. Columns of the tables in FROM cannot be returned; read them with a separate SELECT."));
        }
        let returning = self.translate_returning(
            update.returning_clause.as_ref(),
            relation,
            &update.from_clause,
        )?;
        let with = self.translate_with_clause(&update.with_clause)?;

        Ok(ast::Stmt::Update(ast::Update {
            with,
            or_conflict: None,
            tbl_name,
            indexed: None,
            sets,
            from,
            where_clause,
            returning,
        }))
    }

    fn translate_delete(
        &self,
        delete: &pg_query::protobuf::DeleteStmt,
    ) -> Result<ast::Stmt, ParseError> {
        // Extract table name
        let relation = delete
            .relation
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("DELETE missing target table"))?;
        let tbl_name = self.qualified_name_from_range_var(relation)?;

        if !delete.using_clause.is_empty() {
            return Err(ParseError::not_supported("DELETE ... USING")
                .with_hint("Use DELETE ... WHERE EXISTS (SELECT 1 FROM ... WHERE ...)."));
        }

        // Translate WHERE clause
        let where_clause = if let Some(where_node) = &delete.where_clause {
            Some(Box::new(self.translate_expr(where_node)?))
        } else {
            None
        };

        let returning =
            self.translate_returning(delete.returning_clause.as_ref(), relation, &[])?;
        let with = self.translate_with_clause(&delete.with_clause)?;

        Ok(ast::Stmt::Delete {
            with,
            tbl_name,
            indexed: None,
            where_clause,
            returning,
            truncate: false,
        })
    }

    fn translate_select(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::Select, ParseError> {
        // Top-level SELECT INTO is intercepted (and its IntoClause stripped)
        // before translation, so an INTO seen here is in a nested position,
        // which PG rejects during parse analysis.
        if select.into_clause.is_some() {
            return Err(ParseError::syntax_error(
                "SELECT ... INTO is not allowed here",
            ));
        }

        if !select.locking_clause.is_empty() {
            return Err(ParseError::not_supported(
                "SELECT ... FOR UPDATE / FOR SHARE",
            ));
        }

        if is_set_operation(select) {
            return self.translate_set_operation(select);
        }

        // VALUES clause: standalone VALUES (1,'a'), (2,'b') ...
        if is_values(select) {
            let body = ast::SelectBody {
                select: ast::OneSelect::Values(self.translate_values(&select.values_lists, 0)?.0),
                compounds: vec![],
            };
            let order_by = self.translate_select_order_by(&select.sort_clause)?;
            let limit = self.translate_select_limit(select)?;
            let with = self.translate_with_clause(&select.with_clause)?;
            return Ok(ast::Select {
                with,
                body,
                order_by,
                limit,
            });
        }

        // Regular SELECT — translate FROM, columns, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT
        let from_clause = if !select.from_clause.is_empty() {
            Some(self.translate_from_items(&select.from_clause)?)
        } else {
            None
        };

        let target_list = &select.target_list;
        if target_list.is_empty() {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "SELECT requires at least one column or expression".to_string(),
            ));
        }

        let result_columns = self.translate_target_list(target_list)?;

        let where_clause = if let Some(where_clause) = &select.where_clause {
            Some(self.translate_expr(where_clause)?)
        } else {
            None
        };

        let order_by = self.translate_select_order_by(&select.sort_clause)?;

        let distinctness = self.translate_distinct_clause(select)?;

        let group_by = self.translate_group_by(&select.group_clause, &select.having_clause)?;

        let window_clause = self.translate_window_clause(&select.window_clause)?;

        let limit = self.translate_select_limit(select)?;

        let one_select = ast::OneSelect::Select {
            distinctness,
            columns: result_columns,
            from: from_clause,
            where_clause: where_clause.map(Box::new),
            group_by,
            window_clause,
        };

        let select_body = ast::SelectBody {
            select: one_select,
            compounds: vec![],
        };

        let with = self.translate_with_clause(&select.with_clause)?;

        Ok(ast::Select {
            with,
            body: select_body,
            order_by,
            limit,
        })
    }

    /// Translates a set operation to a list that core runs from the left. A right input that is
    /// itself a set operation becomes a subquery in FROM, so its columns get types first.
    /// Example: `SELECT 1 UNION (SELECT 2 EXCEPT SELECT 3)`.
    fn translate_set_operation(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::Select, ParseError> {
        let mut right_operands = Vec::new();
        let mut leftmost = select;
        loop {
            let operator = compound_operator(leftmost)?;
            let (Some(larg), Some(rarg)) = (&leftmost.larg, &leftmost.rarg) else {
                return Err(ParseError::internal_error(
                    "set operation is missing an operand".to_string(),
                ));
            };
            right_operands.push((operator, rarg.as_ref()));
            leftmost = larg;
            if !is_set_operation(leftmost) || has_own_select_clauses(leftmost) {
                break;
            }
        }

        if (is_set_operation(leftmost) || has_own_select_clauses(leftmost))
            && !self.has_distinct_output_names(leftmost)
        {
            return Err(ParseError::not_supported(
                "a parenthesized leading set operation operand without distinct column names",
            )
            .with_hint("Give the columns of the first operand distinct names with AS."));
        }
        let first_select = self.translate_compound_operand(leftmost)?;
        let compounds = right_operands
            .into_iter()
            .rev()
            .map(|(operator, rarg)| {
                Ok(ast::CompoundSelect {
                    operator,
                    select: self.translate_compound_operand(rarg)?,
                })
            })
            .collect::<Result<Vec<_>, ParseError>>()?;

        let order_by = self.translate_select_order_by(&select.sort_clause)?;
        // FIXME(pg-collation): core reads `ORDER BY a COLLATE "C"` of a set operation with
        // SQLite's rule and looks for "C" among the engine's collations. PostgreSQL's
        // transformSetOperationStmt takes only a result column name or number there, so it
        // refuses every COLLATE term with this error. A port of that rule replaces this check.
        let is_collate = |node: &pg_query::protobuf::Node| {
            use pg_query::protobuf::node::Node;
            matches!(&node.node, Some(Node::SortBy(sort_by))
                if matches!(sort_by.node.as_deref().and_then(|expr| expr.node.as_ref()),
                    Some(Node::CollateClause(_))))
        };
        if select.sort_clause.iter().any(is_collate) {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
            )
            .with_hint(
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ));
        }
        let limit = self.translate_select_limit(select)?;
        let with = self.translate_with_clause(&select.with_clause)?;

        Ok(ast::Select {
            with,
            body: ast::SelectBody {
                select: first_select,
                compounds,
            },
            order_by,
            limit,
        })
    }

    fn has_distinct_output_names(&self, stmt: &pg_query::protobuf::SelectStmt) -> bool {
        use pg_query::protobuf::node::Node;
        let mut leaf = stmt;
        while is_set_operation(leaf) {
            let Some(larg) = &leaf.larg else {
                return false;
            };
            leaf = larg;
        }
        if leaf.target_list.is_empty() {
            return !leaf.values_lists.is_empty();
        }
        let mut names = std::collections::HashSet::new();
        for target in &leaf.target_list {
            let Some(Node::ResTarget(res_target)) = &target.node else {
                return false;
            };
            let Some(val) = res_target.val.as_deref() else {
                return false;
            };
            if let Some(Node::ColumnRef(col_ref)) = &val.node {
                if col_ref
                    .fields
                    .last()
                    .is_some_and(|f| matches!(f.node, Some(Node::AStar(_))))
                {
                    return false;
                }
            }
            let name = if res_target.name.is_empty() {
                match derived_column_name(val) {
                    Some(ColumnName::Known(name)) => name,
                    // Only the binding of the query knows this name.
                    Some(ColumnName::OfStarSubquery) => return false,
                    None if matches!(val.node, Some(Node::AConst(_))) => "?column?".to_string(),
                    None => return false,
                }
            } else {
                res_target.name.clone()
            };
            if !names.insert(name.clone()) {
                return false;
            }
        }
        true
    }

    fn translate_compound_operand(
        &self,
        stmt: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::OneSelect, ParseError> {
        if !is_set_operation(stmt) && !has_own_select_clauses(stmt) {
            return self.translate_one_select(stmt);
        }
        Ok(ast::OneSelect::Select {
            distinctness: None,
            columns: vec![ast::ResultColumn::Star],
            from: Some(ast::FromClause {
                select: Box::new(ast::SelectTable::Select {
                    select: self.translate_select(stmt)?,
                    alias: None,
                    lateral: false,
                    set_operation_input: !is_set_operation(stmt),
                }),
                joins: vec![],
            }),
            where_clause: None,
            group_by: None,
            window_clause: vec![],
        })
    }

    /// Translate a single leaf SELECT (no set operations) into a OneSelect.
    fn translate_one_select(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::OneSelect, ParseError> {
        // The first leaf of a compound can carry an IntoClause, which PG
        // treats as CREATE TABLE AS; reject it rather than implement that
        // form. A later leaf is rejected here too, when it is translated.
        if select.into_clause.is_some() {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "SELECT ... INTO is not allowed here",
            ));
        }
        if !select.locking_clause.is_empty() {
            return Err(ParseError::not_supported(
                "SELECT ... FOR UPDATE / FOR SHARE",
            ));
        }

        if is_values(select) {
            return Ok(ast::OneSelect::Values(
                self.translate_values(&select.values_lists, 0)?.0,
            ));
        }

        let from_clause = if !select.from_clause.is_empty() {
            Some(self.translate_from_items(&select.from_clause)?)
        } else {
            None
        };

        let target_list = &select.target_list;
        if target_list.is_empty() {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "SELECT requires at least one column or expression".to_string(),
            ));
        }

        let result_columns = self.translate_target_list(target_list)?;

        let where_clause = if let Some(where_clause) = &select.where_clause {
            Some(self.translate_expr(where_clause)?)
        } else {
            None
        };

        let distinctness = self.translate_distinct_clause(select)?;

        let group_by = self.translate_group_by(&select.group_clause, &select.having_clause)?;

        let window_clause = self.translate_window_clause(&select.window_clause)?;

        Ok(ast::OneSelect::Select {
            distinctness,
            columns: result_columns,
            from: from_clause,
            where_clause: where_clause.map(Box::new),
            group_by,
            window_clause,
        })
    }

    /// A plain DISTINCT is a list of one empty node; DISTINCT ON is the list of its expressions.
    fn translate_distinct_clause(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<Option<ast::SelectDistinctness>, ParseError> {
        let distinct_clause = &select.distinct_clause;
        if distinct_clause.is_empty() {
            return Ok(None);
        }
        if distinct_clause.iter().all(|node| node.node.is_none()) {
            return Ok(Some(ast::SelectDistinctness::Distinct));
        }
        Self::reject_constant_that_is_not_a_position(distinct_clause, "DISTINCT ON")?;
        let exprs = distinct_clause
            .iter()
            .map(|node| self.translate_expr(node).map(Box::new))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(ast::SelectDistinctness::DistinctOn(exprs)))
    }

    /// Translate multiple FROM items. The first becomes the primary table,
    /// subsequent items become comma-joins (implicit cross join).
    fn translate_from_items(
        &self,
        from_items: &[pg_query::protobuf::Node],
    ) -> Result<ast::FromClause, ParseError> {
        let mut from_clause = self.translate_from_clause(&from_items[0])?;
        // Additional FROM items are comma-joins (implicit cross join)
        for item in &from_items[1..] {
            let table = match &item.node {
                Some(pg_query::protobuf::node::Node::RangeVar(range_var)) => {
                    self.translate_range_var(range_var)?
                }
                Some(pg_query::protobuf::node::Node::JoinExpr(join_expr)) => {
                    // A JoinExpr as a comma-separated item — flatten its joins
                    let nested = self.translate_join_expr(join_expr)?;
                    if nested.joins.iter().any(join_keeps_unmatched_right_rows) {
                        return Err(ParseError::sqlstate(
                            ERRCODE_FEATURE_NOT_SUPPORTED,
                            "RIGHT and FULL joins after a comma in FROM are not supported"
                                .to_string(),
                        )
                        .with_hint(
                            "Write a CROSS JOIN (b RIGHT JOIN c ON ...) instead of the comma.",
                        ));
                    }
                    from_clause.joins.push(ast::JoinedSelectTable {
                        operator: ast::JoinOperator::Comma,
                        table: nested.select,
                        constraint: None,
                    });
                    from_clause.joins.extend(nested.joins);
                    continue;
                }
                Some(pg_query::protobuf::node::Node::RangeFunction(range_func)) => {
                    self.translate_range_function(range_func)?
                }
                Some(pg_query::protobuf::node::Node::RangeSubselect(range_sub)) => {
                    self.translate_range_subselect(range_sub)?
                }
                other => return Err(unsupported_from_item(other.as_ref())),
            };
            from_clause.joins.push(ast::JoinedSelectTable {
                operator: ast::JoinOperator::Comma,
                table: Box::new(table),
                constraint: None,
            });
        }
        Ok(from_clause)
    }

    fn translate_from_clause(
        &self,
        from_item: &pg_query::protobuf::Node,
    ) -> Result<ast::FromClause, ParseError> {
        match &from_item.node {
            Some(pg_query::protobuf::node::Node::RangeVar(range_var)) => {
                let select_table = self.translate_range_var(range_var)?;

                Ok(ast::FromClause {
                    select: Box::new(select_table),
                    joins: vec![],
                })
            }
            Some(pg_query::protobuf::node::Node::JoinExpr(join_expr)) => {
                self.translate_join_expr(join_expr)
            }
            Some(pg_query::protobuf::node::Node::RangeSubselect(range_sub)) => {
                let select_table = self.translate_range_subselect(range_sub)?;
                Ok(ast::FromClause {
                    select: Box::new(select_table),
                    joins: vec![],
                })
            }
            Some(pg_query::protobuf::node::Node::RangeFunction(range_func)) => {
                let select_table = self.translate_range_function(range_func)?;
                Ok(ast::FromClause {
                    select: Box::new(select_table),
                    joins: vec![],
                })
            }
            other => Err(unsupported_from_item(other.as_ref())),
        }
    }

    fn translate_range_var(
        &self,
        range_var: &pg_query::protobuf::RangeVar,
    ) -> Result<ast::SelectTable, ParseError> {
        reject_column_aliases(&range_var.alias, "a table")?;
        let mut qualified_name = self.qualified_name_from_range_var(range_var)?;
        // The FROM item carries the alias; a name that carried it too would
        // print it twice in stored SQL.
        qualified_name.alias = None;
        let alias = match &range_var.alias {
            Some(a) => Some(a.aliasname.clone()),
            None if qualified_name.name.as_str() != range_var.relname => {
                Some(range_var.relname.clone())
            }
            None => None,
        }
        .map(|name| ast::As::Elided(exact_name(name)));

        Ok(ast::SelectTable::Table(qualified_name, alias, None))
    }

    fn translate_range_subselect(
        &self,
        range_sub: &pg_query::protobuf::RangeSubselect,
    ) -> Result<ast::SelectTable, ParseError> {
        let subquery_node = range_sub.subquery.as_ref().ok_or_else(|| {
            ParseError::internal_error("RangeSubselect missing subquery".to_string())
        })?;
        let select_stmt = match &subquery_node.node {
            Some(pg_query::protobuf::node::Node::SelectStmt(s)) => s,
            _ => {
                return Err(ParseError::internal_error(
                    "RangeSubselect subquery is not a SelectStmt".to_string(),
                ));
            }
        };
        let mut select = self.translate_select(select_stmt)?;
        if let Some(alias) = &range_sub.alias {
            rename_result_columns(&mut select, &alias.aliasname, alias_column_names(alias)?)?;
        }
        let alias = range_sub
            .alias
            .as_ref()
            .map(|a| ast::As::Elided(exact_name(a.aliasname.clone())));
        Ok(ast::SelectTable::Select {
            select,
            alias,
            lateral: range_sub.lateral,
            set_operation_input: false,
        })
    }

    /// Translates a function in FROM to a table call. The typer resolves it in pg_proc.
    fn translate_range_function(
        &self,
        range_func: &pg_query::protobuf::RangeFunction,
    ) -> Result<ast::SelectTable, ParseError> {
        use pg_query::protobuf::node::Node;

        // FIXME(pg-range-function): ROWS FROM with several functions runs them side by side.
        // `ast::SelectTable::TableCall` holds one call.
        let [func_item] = range_func.functions.as_slice() else {
            return Err(ParseError::not_supported(
                "ROWS FROM with several functions",
            ));
        };
        // Each item is a list of the call and its column definition list.
        let Some(Node::List(item)) = &func_item.node else {
            return Err(ParseError::internal_error(
                "a function in FROM is not a list",
            ));
        };
        let [call, item_definitions] = item.items.as_slice() else {
            return Err(ParseError::internal_error(
                "a function in FROM is not a call and a column definition list",
            ));
        };
        // PostgreSQL turns a plain `unnest(a, b)` into `unnest(a), unnest(b)` side by side.
        if let Some(Node::FuncCall(func_call)) = &call.node {
            let unnest_name = matches!(
                func_call.funcname.as_slice(),
                [name] if matches!(&name.node, Some(Node::String(name)) if name.sval == "unnest")
            );
            if unnest_name
                && func_call.args.len() > 1
                && !function_call_is_decorated(func_call)
                && item_definitions.node.is_none()
            {
                if !range_func.coldeflist.is_empty() {
                    return Err(ParseError::syntax_error(
                        "UNNEST() with multiple arguments cannot have a column definition list",
                    )
                    .with_hint(
                        "Use separate UNNEST() calls inside ROWS FROM(), and attach a column definition list to each one.",
                    ));
                }
                // FIXME(pg-range-function): the separate calls run side by side, as in ROWS FROM.
                return Err(ParseError::not_supported("UNNEST() with several arguments"));
            }
        }
        // ROWS FROM puts the column definition list in the item. A plain call puts it in the
        // RangeFunction.
        if !range_func.coldeflist.is_empty() {
            if item_definitions.node.is_some() {
                return Err(ParseError::syntax_error(
                    "multiple column definition lists are not allowed for the same function",
                ));
            }
            if range_func.ordinality {
                return Err(ParseError::syntax_error(
                    "WITH ORDINALITY cannot be used with a column definition list",
                ));
            }
        }
        let definitions = match &item_definitions.node {
            Some(Node::List(list)) => list.items.as_slice(),
            None => range_func.coldeflist.as_slice(),
            Some(_) => {
                return Err(ParseError::internal_error(
                    "a column definition list is not a list",
                ))
            }
        };
        let definitions = definitions
            .iter()
            .map(|definition| match &definition.node {
                Some(Node::ColumnDef(definition)) => self.translate_column_definition(definition),
                _ => Err(ParseError::internal_error(
                    "a column definition list has an item that is not a column",
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        // CURRENT_DATE, COALESCE(...) and such also land here as one-row functions.
        let Some(Node::FuncCall(func_call)) = &call.node else {
            return Err(ParseError::not_supported(
                "an expression that is not a function call as a function in FROM",
            ));
        };
        if function_call_is_decorated(func_call) {
            return Err(ParseError::not_supported(
                "VARIADIC, *, DISTINCT, ORDER BY, FILTER or OVER on a function in FROM",
            ));
        }
        let args = func_call
            .args
            .iter()
            .map(|arg| self.translate_expr(arg).map(Box::new))
            .collect::<Result<_, _>>()?;
        let alias = range_func
            .alias
            .as_ref()
            .map(|alias| ast::As::Elided(exact_name(alias.aliasname.clone())));
        let aliases = match &range_func.alias {
            Some(alias) => alias_column_names(alias)?
                .into_iter()
                .map(exact_name)
                .collect(),
            None => Vec::new(),
        };
        let columns = (range_func.ordinality || !aliases.is_empty() || !definitions.is_empty())
            .then(|| {
                Box::new(ast::TableCallColumns {
                    ordinality: range_func.ordinality,
                    aliases,
                    definitions,
                })
            });
        // LATERAL changes nothing here: a function in FROM always sees earlier FROM items.
        Ok(ast::SelectTable::TableCall(
            ast::QualifiedName::single(exact_name(function_name(&func_call.funcname)?)),
            args,
            alias,
            columns,
        ))
    }

    /// Translates one column of a function's column definition list.
    fn translate_column_definition(
        &self,
        col_def: &pg_query::protobuf::ColumnDef,
    ) -> Result<ast::ColumnDefinition, ParseError> {
        let type_name = col_def
            .type_name
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("column definition missing type"))?;
        if type_name.setof {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_TABLE_DEFINITION,
                format!("column \"{}\" cannot be declared SETOF", col_def.colname),
            ));
        }
        Ok(ast::ColumnDefinition {
            col_name: exact_name(&col_def.colname),
            col_type: Some(self.translate_type_name(type_name)?),
            constraints: column_collation(col_def)?.into_iter().collect(),
        })
    }

    fn translate_join_expr(
        &self,
        join_expr: &pg_query::protobuf::JoinExpr,
    ) -> Result<ast::FromClause, ParseError> {
        // Flatten the left-deep join tree: collect the primary table and all joins
        let mut joins = Vec::new();
        let primary_table = self.flatten_join_tree(join_expr, &mut joins)?;

        Ok(ast::FromClause {
            select: Box::new(primary_table),
            joins,
        })
    }

    fn flatten_join_tree(
        &self,
        join_expr: &pg_query::protobuf::JoinExpr,
        joins: &mut Vec<ast::JoinedSelectTable>,
    ) -> Result<ast::SelectTable, ParseError> {
        if join_expr.alias.is_some() {
            return Err(
                ParseError::not_supported("an alias on a parenthesized JOIN")
                    .with_hint("Use a subquery: (SELECT ... FROM a JOIN b ...) AS j."),
            );
        }
        if join_expr.join_using_alias.is_some() {
            return Err(ParseError::not_supported("JOIN ... USING (...) AS alias").with_hint("Remove the alias after USING (...) and refer to the USING columns without a table name."));
        }

        // Recursively process the left side
        let primary_table = if let Some(larg) = &join_expr.larg {
            match &larg.node {
                Some(pg_query::protobuf::node::Node::RangeVar(range_var)) => {
                    self.translate_range_var(range_var)?
                }
                Some(pg_query::protobuf::node::Node::JoinExpr(nested_join)) => {
                    self.flatten_join_tree(nested_join, joins)?
                }
                Some(pg_query::protobuf::node::Node::RangeSubselect(range_sub)) => {
                    self.translate_range_subselect(range_sub)?
                }
                Some(pg_query::protobuf::node::Node::RangeFunction(range_func)) => {
                    self.translate_range_function(range_func)?
                }
                other => return Err(unsupported_from_item(other.as_ref())),
            }
        } else {
            return Err(ParseError::internal_error(
                "Missing left side of JOIN".to_string(),
            ));
        };

        // Process the right side
        let right_table = if let Some(rarg) = &join_expr.rarg {
            match &rarg.node {
                Some(pg_query::protobuf::node::Node::RangeVar(range_var)) => {
                    self.translate_range_var(range_var)?
                }
                Some(pg_query::protobuf::node::Node::JoinExpr(nested_join)) => {
                    ast::SelectTable::Sub(self.translate_join_expr(nested_join)?, None)
                }
                Some(pg_query::protobuf::node::Node::RangeSubselect(range_sub)) => {
                    self.translate_range_subselect(range_sub)?
                }
                Some(pg_query::protobuf::node::Node::RangeFunction(range_func)) => {
                    self.translate_range_function(range_func)?
                }
                other => return Err(unsupported_from_item(other.as_ref())),
            }
        } else {
            return Err(ParseError::internal_error(
                "Missing right side of JOIN".to_string(),
            ));
        };

        // Map pg_query JoinType to Turso JoinOperator
        let pg_jt = PgJoinType::try_from(join_expr.jointype).unwrap_or(PgJoinType::Undefined);
        let mut jt = match pg_jt {
            PgJoinType::JoinInner => ast::JoinType::INNER,
            PgJoinType::JoinLeft => ast::JoinType::LEFT | ast::JoinType::OUTER,
            PgJoinType::JoinRight => ast::JoinType::RIGHT | ast::JoinType::OUTER,
            PgJoinType::JoinFull => {
                ast::JoinType::LEFT | ast::JoinType::RIGHT | ast::JoinType::OUTER
            }
            other => unreachable!("the grammar gives no join of the kind {other:?}"),
        };
        if join_expr.is_natural {
            jt |= ast::JoinType::NATURAL;
        }
        let operator = ast::JoinOperator::TypedJoin(if jt.is_empty() { None } else { Some(jt) });

        // Translate join constraint (ON / USING)
        let constraint = if let Some(quals) = &join_expr.quals {
            Some(ast::JoinConstraint::On(Box::new(
                self.translate_expr(quals)?,
            )))
        } else if !join_expr.using_clause.is_empty() {
            let names = extract_key_columns(&join_expr.using_clause)?
                .into_iter()
                .map(exact_name)
                .collect();
            Some(ast::JoinConstraint::Using(names))
        } else {
            None
        };

        joins.push(ast::JoinedSelectTable {
            operator,
            table: Box::new(right_table),
            constraint,
        });

        Ok(primary_table)
    }

    fn translate_target_list(
        &self,
        target_list: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::ResultColumn>, ParseError> {
        let mut result_columns = Vec::new();

        for target in target_list {
            match &target.node {
                Some(pg_query::protobuf::node::Node::ResTarget(res_target)) => {
                    if let Some(val) = &res_target.val {
                        // Check if this is a SELECT *
                        if let Some(pg_query::protobuf::node::Node::AStar(_)) = &val.node {
                            result_columns.push(ast::ResultColumn::Star);
                        } else if let Some(pg_query::protobuf::node::Node::ColumnRef(col_ref)) =
                            &val.node
                        {
                            // Check if this is a star reference (* or table.*)
                            if let Some(last) = col_ref.fields.last() {
                                if let Some(pg_query::protobuf::node::Node::AStar(_)) = &last.node {
                                    if col_ref.fields.len() == 1 {
                                        // SELECT *
                                        result_columns.push(ast::ResultColumn::Star);
                                    } else {
                                        let [table, _] = col_ref.fields.as_slice() else {
                                            return Err(ParseError::not_supported(
                                                "schema.table.* in a select list",
                                            )
                                            .with_hint("Write table.* without the schema."));
                                        };
                                        let Some(pg_query::protobuf::node::Node::String(s)) =
                                            &table.node
                                        else {
                                            return Err(ParseError::internal_error(
                                                "invalid table.* reference",
                                            ));
                                        };
                                        result_columns.push(ast::ResultColumn::TableStar(
                                            exact_name(&s.sval),
                                        ));
                                    }
                                    continue;
                                }
                            }
                            // Regular column reference
                            let expr = self.translate_expr(val)?;
                            let alias: Option<ast::As> = if res_target.name.is_empty() {
                                // The row id is not a declared column, so the engine has no name
                                // for the result column. The alias names it.
                                last_string(&col_ref.fields)
                                    .filter(|name| *name == ROW_ID_NAME)
                                    .map(|name| ast::As::Elided(exact_name(name)))
                            } else {
                                Some(ast::As::Elided(exact_name(&res_target.name)))
                            };
                            result_columns.push(ast::ResultColumn::Expr(Box::new(expr), alias));
                        } else {
                            let expr = self.translate_expr(val)?;
                            let alias: Option<ast::As> = if res_target.name.is_empty() {
                                match derived_column_name(val) {
                                    Some(ColumnName::Known(name)) => {
                                        Some(ast::As::Elided(exact_name(name)))
                                    }
                                    // The binding of the query names the column.
                                    Some(ColumnName::OfStarSubquery) => None,
                                    None => {
                                        Some(ast::As::ImplicitColumnName(exact_name("?column?")))
                                    }
                                }
                            } else {
                                Some(ast::As::Elided(exact_name(&res_target.name)))
                            };
                            result_columns.push(ast::ResultColumn::Expr(Box::new(expr), alias));
                        }
                    }
                }
                _ => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_FEATURE_NOT_SUPPORTED,
                        "Unsupported target list item".to_string(),
                    ));
                }
            }
        }

        Ok(result_columns)
    }

    pub(crate) fn translate_expr(
        &self,
        node: &pg_query::protobuf::Node,
    ) -> Result<ast::Expr, ParseError> {
        match &node.node {
            Some(pg_query::protobuf::node::Node::ColumnRef(col_ref)) => {
                self.translate_column_ref(col_ref)
            }
            Some(pg_query::protobuf::node::Node::AConst(a_const)) => self.translate_const(a_const),
            Some(pg_query::protobuf::node::Node::AExpr(a_expr)) => self.translate_a_expr(a_expr),
            Some(pg_query::protobuf::node::Node::BoolExpr(bool_expr)) => {
                self.translate_bool_expr(bool_expr)
            }
            Some(pg_query::protobuf::node::Node::FuncCall(func_call)) => {
                self.translate_func_call(func_call)
            }
            Some(pg_query::protobuf::node::Node::CaseExpr(case_expr)) => {
                self.translate_case_expr(case_expr)
            }
            Some(pg_query::protobuf::node::Node::CollateClause(collate)) => {
                self.translate_collate_clause(collate)
            }
            Some(pg_query::protobuf::node::Node::TypeCast(type_cast)) => {
                self.translate_type_cast(type_cast)
            }
            Some(pg_query::protobuf::node::Node::SubLink(sub_link)) => {
                self.translate_sublink(sub_link)
            }
            Some(pg_query::protobuf::node::Node::RowExpr(row)) => self.translate_row_expr(row),
            Some(pg_query::protobuf::node::Node::NullTest(null_test)) => {
                self.translate_null_test(null_test)
            }
            Some(pg_query::protobuf::node::Node::ParamRef(param_ref)) => {
                self.translate_param_ref(param_ref)
            }
            Some(pg_query::protobuf::node::Node::BooleanTest(bt)) => {
                self.translate_boolean_test(bt)
            }
            Some(pg_query::protobuf::node::Node::CoalesceExpr(coalesce)) => {
                self.translate_coalesce(coalesce)
            }
            Some(pg_query::protobuf::node::Node::MinMaxExpr(minmax)) => {
                self.translate_min_max(minmax)
            }
            Some(pg_query::protobuf::node::Node::SqlvalueFunction(svf)) => {
                self.translate_sql_value_function(svf)
            }
            Some(pg_query::protobuf::node::Node::SetToDefault(_)) => {
                // DEFAULT in a VALUES row — core's resolve_defaults_in_row()
                // replaces Expr::Default with the column's schema default.
                Ok(ast::Expr::Default)
            }
            Some(pg_query::protobuf::node::Node::AArrayExpr(array_expr)) => {
                self.translate_array_expr(array_expr)
            }
            Some(pg_query::protobuf::node::Node::AIndirection(indirection)) => {
                self.translate_indirection(indirection)
            }
            Some(pg_query::protobuf::node::Node::NamedArgExpr(_)) => Err(
                ParseError::not_supported("a named argument in a function call"),
            ),
            Some(pg_query::protobuf::node::Node::AStar(_)) => {
                // SELECT * - this should be handled as ResultColumn::Star in translate_target_list
                Err(ParseError::internal_error(
                    "AStar should not be translated as expression".to_string(),
                ))
            }
            Some(pg_query::protobuf::node::Node::JsonParseExpr(_)) => {
                Err(ParseError::not_supported("JSON()"))
            }
            Some(pg_query::protobuf::node::Node::JsonScalarExpr(_)) => {
                Err(ParseError::not_supported("JSON_SCALAR()"))
            }
            Some(pg_query::protobuf::node::Node::JsonSerializeExpr(_)) => {
                Err(ParseError::not_supported("JSON_SERIALIZE()"))
            }
            Some(pg_query::protobuf::node::Node::JsonObjectConstructor(_)) => {
                Err(ParseError::not_supported("JSON_OBJECT()"))
            }
            Some(
                pg_query::protobuf::node::Node::JsonArrayConstructor(_)
                | pg_query::protobuf::node::Node::JsonArrayQueryConstructor(_),
            ) => Err(ParseError::not_supported("JSON_ARRAY()")),
            Some(pg_query::protobuf::node::Node::JsonObjectAgg(_)) => {
                Err(ParseError::not_supported("JSON_OBJECTAGG()"))
            }
            Some(pg_query::protobuf::node::Node::JsonArrayAgg(_)) => {
                Err(ParseError::not_supported("JSON_ARRAYAGG()"))
            }
            // FIXME(pg-grouping-sets): ROLLUP, CUBE and GROUPING SETS group a row several times.
            // Core groups by one key list. A plan with several groupings replaces this.
            Some(pg_query::protobuf::node::Node::GroupingSet(grouping_set)) => {
                Err(ParseError::not_supported(match grouping_set.kind() {
                    pg_query::protobuf::GroupingSetKind::GroupingSetRollup => "ROLLUP",
                    pg_query::protobuf::GroupingSetKind::GroupingSetCube => "CUBE",
                    _ => "GROUPING SETS",
                }))
            }
            Some(pg_query::protobuf::node::Node::GroupingFunc(_)) => {
                Err(ParseError::not_supported("GROUPING()"))
            }
            // FIXME(pg-xml): tursopg has no xml type and no xml functions.
            Some(
                pg_query::protobuf::node::Node::XmlExpr(_)
                | pg_query::protobuf::node::Node::XmlSerialize(_),
            ) => Err(ParseError::not_supported("an XML function")),
            Some(pg_query::protobuf::node::Node::JsonIsPredicate(_)) => {
                Err(ParseError::not_supported("IS JSON"))
            }
            Some(pg_query::protobuf::node::Node::JsonFuncExpr(_)) => Err(
                ParseError::not_supported("JSON_EXISTS(), JSON_QUERY() and JSON_VALUE()"),
            ),
            Some(pg_query::protobuf::node::Node::MergeSupportFunc(_)) => {
                Err(ParseError::not_supported("MERGE_ACTION()"))
            }
            // FIXME(pg-parse-nodes): other expression nodes are not translated. Each gets an arm
            // when a test needs it.
            other => Err(ParseError::not_supported(format!(
                "an expression of the kind {}",
                parse_node_name(other.as_ref())
            ))),
        }
    }

    /// Translates a column reference.
    #[inline(never)]
    fn translate_column_ref(
        &self,
        col_ref: &pg_query::protobuf::ColumnRef,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::node::Node;

        let (names, star) = match col_ref.fields.split_last() {
            Some((last, names)) if matches!(last.node, Some(Node::AStar(_))) => (names, true),
            _ => (col_ref.fields.as_slice(), false),
        };
        let names = extract_key_columns(names)?;
        if star {
            return match names.as_slice() {
                [] => Err(ParseError::internal_error(
                    "* is not an expression".to_string(),
                )),
                // `t.*` in an expression is the whole row of `t`.
                // The AST writes it as `Qualified(t, "*")`.
                [table] => Ok(ast::Expr::Qualified(
                    exact_name(table.clone()),
                    exact_name("*"),
                )),
                _ => Err(ParseError::not_supported("schema.table.* in an expression")),
            };
        }
        match names.as_slice() {
            [] => Err(ParseError::internal_error(
                "Empty column reference".to_string(),
            )),
            [column] => Ok(ast::Expr::Id(exact_name(column.clone()))),
            [table, column] => Ok(ast::Expr::Qualified(
                exact_name(table.clone()),
                exact_name(column.clone()),
            )),
            // schema.table.column. The table name is not mapped: FROM aliases
            // a renamed table with its original name.
            [schema, table, column] => Ok(ast::Expr::DoublyQualified(
                exact_name(schema_qualifier(schema)?),
                exact_name(table.clone()),
                exact_name(column.clone()),
            )),
            _ => Err(ParseError::not_supported("a cross-database reference")),
        }
    }

    /// Translates a COLLATE clause. The typer looks up the collation name.
    #[inline(never)]
    fn translate_collate_clause(
        &self,
        collate: &pg_query::protobuf::CollateClause,
    ) -> Result<ast::Expr, ParseError> {
        let arg = collate.arg.as_ref().ok_or_else(|| {
            ParseError::internal_error("COLLATE clause missing inner expression".to_string())
        })?;
        Ok(ast::Expr::Collate(
            Box::new(self.translate_operand(arg)?),
            collation_name(&collate.collname)?,
        ))
    }

    /// Translates a type cast: `CAST(x AS t)`, `x::t` or `t 'literal'`.
    #[inline(never)]
    fn translate_type_cast(
        &self,
        type_cast: &pg_query::protobuf::TypeCast,
    ) -> Result<ast::Expr, ParseError> {
        let arg = type_cast
            .arg
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("TypeCast missing arg".to_string()))?;
        let type_name = type_cast
            .type_name
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("TypeCast missing type_name".to_string()))?;
        Ok(ast::Expr::Cast {
            expr: Box::new(self.translate_expr(arg)?),
            type_name: Some(self.translate_type_name(type_name)?),
        })
    }

    /// Translates a row constructor: `ROW(a, b)` or `(a, b)`.
    #[inline(never)]
    fn translate_row_expr(
        &self,
        row: &pg_query::protobuf::RowExpr,
    ) -> Result<ast::Expr, ParseError> {
        let values = row
            .args
            .iter()
            .map(|arg| {
                refuse_star_to_expand(arg, "a row constructor")?;
                self.translate_expr(arg)
            })
            .collect::<Result<_, _>>()?;
        Ok(unresolved(ast::Unresolved::Row(values)))
    }

    /// Translates an IS [NOT] NULL test.
    #[inline(never)]
    fn translate_null_test(
        &self,
        null_test: &pg_query::protobuf::NullTest,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::NullTestType;
        let arg = null_test
            .arg
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("NullTest missing arg".to_string()))?;
        let arg = Box::new(self.translate_operand(arg)?);
        match null_test.nulltesttype() {
            NullTestType::IsNull => Ok(ast::Expr::IsNull(arg)),
            NullTestType::IsNotNull => Ok(ast::Expr::NotNull(arg)),
            NullTestType::Undefined => Err(ParseError::internal_error(
                "NullTest without a test".to_string(),
            )),
        }
    }

    /// Translates a parameter reference such as $1.
    #[inline(never)]
    fn translate_param_ref(
        &self,
        param_ref: &pg_query::protobuf::ParamRef,
    ) -> Result<ast::Expr, ParseError> {
        let index = u32::try_from(param_ref.number)
            .ok()
            .and_then(std::num::NonZeroU32::new)
            .ok_or_else(|| {
                ParseError::sqlstate(
                    ERRCODE_UNDEFINED_PARAMETER,
                    format!("there is no parameter ${}", param_ref.number),
                )
            })?;
        let parameter = match self.parameter_types.get(index.get() as usize - 1) {
            Some(ty) => ast::Parameter {
                index,
                kind: ast::ParameterKind::Declared(Box::new(ty.clone())),
            },
            None => ast::Parameter::numbered(index),
        };
        Ok(ast::Expr::Parameter(parameter))
    }

    /// Translates an IS [NOT] TRUE, FALSE or UNKNOWN test.
    #[inline(never)]
    fn translate_boolean_test(
        &self,
        bt: &pg_query::protobuf::BooleanTest,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::BoolTestType;
        let arg = bt
            .arg
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("BooleanTest missing arg"))?;
        let test = match bt.booltesttype() {
            BoolTestType::IsTrue => ast::BooleanTest::IsTrue,
            BoolTestType::IsNotTrue => ast::BooleanTest::IsNotTrue,
            BoolTestType::IsFalse => ast::BooleanTest::IsFalse,
            BoolTestType::IsNotFalse => ast::BooleanTest::IsNotFalse,
            BoolTestType::IsUnknown => ast::BooleanTest::IsUnknown,
            BoolTestType::IsNotUnknown => ast::BooleanTest::IsNotUnknown,
            BoolTestType::Undefined => {
                return Err(ParseError::internal_error("BooleanTest without a test"))
            }
        };
        Ok(unresolved(ast::Unresolved::BooleanTest {
            arg: self.translate_operand(arg)?,
            test,
        }))
    }

    /// Translates a COALESCE expression.
    #[inline(never)]
    fn translate_coalesce(
        &self,
        coalesce: &pg_query::protobuf::CoalesceExpr,
    ) -> Result<ast::Expr, ParseError> {
        Ok(unresolved(ast::Unresolved::Coalesce(
            self.translate_exprs(&coalesce.args)?,
        )))
    }

    /// Translates a GREATEST or LEAST expression.
    #[inline(never)]
    fn translate_min_max(
        &self,
        minmax: &pg_query::protobuf::MinMaxExpr,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::MinMaxOp;
        let greatest = match minmax.op() {
            MinMaxOp::IsGreatest => true,
            MinMaxOp::IsLeast => false,
            MinMaxOp::Undefined => {
                return Err(ParseError::internal_error("MinMaxExpr: unsupported op"))
            }
        };
        Ok(unresolved(ast::Unresolved::MinMax {
            greatest,
            args: self.translate_exprs(&minmax.args)?,
        }))
    }

    fn translate_exprs(
        &self,
        nodes: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::Expr>, ParseError> {
        nodes.iter().map(|node| self.translate_expr(node)).collect()
    }

    /// Translates a function written without parentheses, such as CURRENT_DATE.
    /// The precision of `CURRENT_TIME(n)` comes as `typmod`.
    #[inline(never)]
    fn translate_sql_value_function(
        &self,
        svf: &pg_query::protobuf::SqlValueFunction,
    ) -> Result<ast::Expr, ParseError> {
        use ast::SqlValueFunction as Function;
        use pg_query::protobuf::SqlValueFunctionOp as Op;
        let (function, has_precision) = match svf.op() {
            Op::SvfopCurrentDate => (Function::CurrentDate, false),
            Op::SvfopCurrentTime => (Function::CurrentTime, false),
            Op::SvfopCurrentTimeN => (Function::CurrentTime, true),
            Op::SvfopCurrentTimestamp => (Function::CurrentTimestamp, false),
            Op::SvfopCurrentTimestampN => (Function::CurrentTimestamp, true),
            Op::SvfopLocaltime => (Function::LocalTime, false),
            Op::SvfopLocaltimeN => (Function::LocalTime, true),
            Op::SvfopLocaltimestamp => (Function::LocalTimestamp, false),
            Op::SvfopLocaltimestampN => (Function::LocalTimestamp, true),
            Op::SvfopCurrentRole => (Function::CurrentRole, false),
            Op::SvfopCurrentUser => (Function::CurrentUser, false),
            Op::SvfopUser => (Function::User, false),
            Op::SvfopSessionUser => (Function::SessionUser, false),
            Op::SvfopCurrentCatalog => (Function::CurrentCatalog, false),
            Op::SvfopCurrentSchema => (Function::CurrentSchema, false),
            Op::SqlvalueFunctionOpUndefined => {
                return Err(ParseError::internal_error(
                    "SQLValueFunction: unsupported op",
                ))
            }
        };
        Ok(unresolved(ast::Unresolved::SqlValueFunction {
            function,
            precision: has_precision.then_some(svf.typmod),
        }))
    }

    /// Translates `ARRAY[a, b]`. In `ARRAY[[1, 2], [3, 4]]` each inner array is an element.
    #[inline(never)]
    fn translate_array_expr(
        &self,
        array_expr: &pg_query::protobuf::AArrayExpr,
    ) -> Result<ast::Expr, ParseError> {
        let elements = array_expr
            .elements
            .iter()
            .map(|element| self.translate_expr(element))
            .collect::<Result<_, _>>()?;
        Ok(unresolved(ast::Unresolved::Array(elements)))
    }

    /// Translates subscripts, slices and fields: `a[1]`, `a[1:2]`, `a[1][2]`, `(t).a[1]`.
    #[inline(never)]
    fn translate_indirection(
        &self,
        indirection: &pg_query::protobuf::AIndirection,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::node::Node;

        let arg = indirection
            .arg
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("AIndirection missing arg"))?;
        let mut expr = self.translate_operand(arg)?;
        // Adjacent subscripts form one multi-dimensional subscript node. In `(a[1:2])[3]` the
        // parentheses make a separate node.
        let mut indices = Vec::new();
        let bound = |bound: &Option<Box<pg_query::protobuf::Node>>| {
            bound
                .as_ref()
                .map(|bound| self.translate_expr(bound))
                .transpose()
        };
        for step in &indirection.indirection {
            match &step.node {
                Some(Node::AIndices(item)) => indices.push(ast::SubscriptIndex {
                    lower: bound(&item.lidx)?,
                    upper: bound(&item.uidx)?,
                    slice: item.is_slice,
                }),
                Some(Node::String(field)) => {
                    // FIXME(pg-field-select): PostgreSQL finds the system columns of a table
                    // too: `(t).ctid`. The engine has none of them.
                    if is_system_column(&field.sval) {
                        return Err(ParseError::not_supported(format!(
                            "the selection of the field {} of a row",
                            field.sval
                        )));
                    }
                    expr = unresolved(ast::Unresolved::FieldSelect {
                        base: subscripted(expr, std::mem::take(&mut indices)),
                        field: field.sval.clone(),
                    });
                }
                Some(Node::AStar(_)) => {
                    return Err(ParseError::not_supported(
                        "the expansion of a composite value with .*",
                    ))
                }
                other => {
                    return Err(ParseError::internal_error(format!(
                        "unexpected indirection {other:?}"
                    )))
                }
            }
        }
        Ok(subscripted(expr, indices))
    }

    /// Translates a constant. A number keeps the scanner's text, so the typer types it as
    /// PostgreSQL does. A string has no type yet.
    fn translate_const(
        &self,
        a_const: &pg_query::protobuf::AConst,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::a_const::Val;

        if a_const.isnull {
            return Ok(ast::Expr::Literal(ast::Literal::Null));
        }
        let val = a_const
            .val
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("Empty constant value".to_string()))?;
        Ok(match val {
            // An integer that fits in 32 bits, also when written as `0x1F`, `0o17` or `1_000`.
            Val::Ival(integer) => {
                ast::Expr::Literal(ast::Literal::Numeric(integer.ival.to_string()))
            }
            // Other numbers keep their text: `1.5`, `1e3`, `99999999999999999999`, `0xFFFFFFFFFF`.
            Val::Fval(float) => ast::Expr::Literal(ast::Literal::Numeric(float.fval.clone())),
            // The AST writes a string constant in quotes.
            Val::Sval(string) => ast::Expr::Literal(ast::Literal::String(format!(
                "'{}'",
                string.sval.replace('\'', "''")
            ))),
            // `B'0101'` is `b0101` and `X'1F'` is `x1F`.
            Val::Bsval(bit_string) => {
                unresolved(ast::Unresolved::BitString(bit_string.bsval.clone()))
            }
            Val::Boolval(boolean) if boolean.boolval => ast::Expr::Literal(ast::Literal::True),
            Val::Boolval(_) => ast::Expr::Literal(ast::Literal::False),
        })
    }

    /// Translates an A_Expr. An operator keeps its name for the typer to resolve.
    fn translate_a_expr(
        &self,
        a_expr: &pg_query::protobuf::AExpr,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::AExprKind;

        let operand = |operand: &Option<Box<pg_query::protobuf::Node>>| {
            let operand = operand
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("an operator without an operand"))?;
            self.translate_operand(operand)
        };
        // No parentheses for an argument that SQL puts in brackets: `x = ANY (b)`, `NULLIF(a, b)`.
        let argument = |argument: &Option<Box<pg_query::protobuf::Node>>| {
            let argument = argument
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("an operator without an operand"))?;
            self.translate_expr(argument)
        };
        match a_expr.kind() {
            // LIKE, ILIKE and SIMILAR TO are the operators `~~`, `~~*` and `~` (`!~~` and so on
            // after NOT). With SIMILAR TO or ESCAPE, the right side is an escape function call.
            AExprKind::AexprOp
            | AExprKind::AexprLike
            | AExprKind::AexprIlike
            | AExprKind::AexprSimilar => Ok(unresolved(ast::Unresolved::Operator {
                name: operator_name(&a_expr.name)?,
                // A prefix operator has no left operand.
                left: a_expr
                    .lexpr
                    .as_ref()
                    .map(|left| self.translate_operand(left))
                    .transpose()?,
                right: operand(&a_expr.rexpr)?,
            })),
            AExprKind::AexprOpAny | AExprKind::AexprOpAll => {
                Ok(unresolved(ast::Unresolved::Quantified {
                    name: operator_name(&a_expr.name)?,
                    all: a_expr.kind() == AExprKind::AexprOpAll,
                    left: operand(&a_expr.lexpr)?,
                    right: argument(&a_expr.rexpr)?,
                }))
            }
            // The grammar names the operator `=` for each of the next three.
            AExprKind::AexprDistinct => Ok(ast::Expr::Binary(
                Box::new(operand(&a_expr.lexpr)?),
                ast::Operator::IsNot,
                Box::new(operand(&a_expr.rexpr)?),
            )),
            AExprKind::AexprNotDistinct => Ok(ast::Expr::Binary(
                Box::new(operand(&a_expr.lexpr)?),
                ast::Operator::Is,
                Box::new(operand(&a_expr.rexpr)?),
            )),
            AExprKind::AexprNullif => Ok(unresolved(ast::Unresolved::NullIf {
                left: argument(&a_expr.lexpr)?,
                right: argument(&a_expr.rexpr)?,
            })),
            AExprKind::AexprIn => self.translate_in_expr(a_expr),
            AExprKind::AexprBetween => self.translate_between_expr(a_expr, false, false),
            AExprKind::AexprNotBetween => self.translate_between_expr(a_expr, true, false),
            AExprKind::AexprBetweenSym => self.translate_between_expr(a_expr, false, true),
            AExprKind::AexprNotBetweenSym => self.translate_between_expr(a_expr, true, true),
            AExprKind::Undefined => Err(ParseError::internal_error(
                "an A_Expr without a kind".to_string(),
            )),
        }
    }

    /// Translates `x [NOT] IN (a, b)`. The grammar names the operator `=` or `<>`.
    fn translate_in_expr(
        &self,
        a_expr: &pg_query::protobuf::AExpr,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::node::Node;

        let lhs = a_expr
            .lexpr
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("Missing left expression for IN operator"))?;
        let Some(Node::List(list)) = a_expr.rexpr.as_ref().and_then(|rexpr| rexpr.node.as_ref())
        else {
            return Err(ParseError::internal_error(
                "Expected list for IN operator right side".to_string(),
            ));
        };
        let not = match operator_name(&a_expr.name)? {
            ast::OperatorName { schema: None, name } if name == "=" => false,
            ast::OperatorName { schema: None, name } if name == "<>" => true,
            name => {
                return Err(ParseError::internal_error(format!(
                    "unexpected operator {name:?} for IN"
                )))
            }
        };
        Ok(ast::Expr::InList {
            lhs: Box::new(self.translate_operand(lhs)?),
            not,
            rhs: list
                .items
                .iter()
                .map(|item| self.translate_expr(item).map(Box::new))
                .collect::<Result<_, _>>()?,
        })
    }

    /// Translates `x [NOT] BETWEEN [SYMMETRIC] a AND b`.
    fn translate_between_expr(
        &self,
        a_expr: &pg_query::protobuf::AExpr,
        not: bool,
        symmetric: bool,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::node::Node;

        let lhs = a_expr
            .lexpr
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("BETWEEN: missing lhs"))?;
        let Some(Node::List(list)) = a_expr.rexpr.as_ref().and_then(|rexpr| rexpr.node.as_ref())
        else {
            return Err(ParseError::internal_error("BETWEEN: missing bounds"));
        };
        let [start, end] = list.items.as_slice() else {
            return Err(ParseError::internal_error("BETWEEN: expected two bounds"));
        };
        let lhs = self.translate_operand(lhs)?;
        let start = self.translate_operand(start)?;
        let end = self.translate_operand(end)?;
        Ok(if symmetric {
            unresolved(ast::Unresolved::BetweenSymmetric {
                lhs,
                not,
                start,
                end,
            })
        } else {
            ast::Expr::Between {
                lhs: Box::new(lhs),
                not,
                start: Box::new(start),
                end: Box::new(end),
            }
        })
    }

    /// Translates the body of an SQL function that is one SELECT of one expression.
    /// Example: the body `SELECT $1 + 1` becomes `$1 + 1`.
    pub fn translate_function_body(&self, source: &str) -> Result<ast::Expr, ParseError> {
        self.translate_expr(&selected_value(source)?)
    }

    /// Translates the body of an SQL function that is one SELECT that reads tables, to a scalar
    /// subquery: the first column of the first row, or NULL when there is no row.
    pub fn translate_function_query(&self, source: &str) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::SetOperation;

        // Workaround: LIMIT 1 on a subquery matches PostgreSQL only for a plain one-column SELECT.
        // FIXME(pg-fmgr-sql): an executor of SQL function bodies replaces this.
        let unsupported = || {
            ParseError::not_supported("a function body that is not one plain SELECT of one column")
        };
        let parse_result = crate::parse(source)?;
        let [statement] = parse_result.protobuf.stmts.as_slice() else {
            return Err(unsupported());
        };
        let Some(Node::SelectStmt(select)) = statement.stmt.as_ref().and_then(|s| s.node.as_ref())
        else {
            return Err(unsupported());
        };
        let has_other_clauses = !select.values_lists.is_empty()
            || select.limit_count.is_some()
            || select.limit_offset.is_some()
            || !select.locking_clause.is_empty()
            || select.with_clause.is_some()
            || select.into_clause.is_some()
            || select.op() != SetOperation::SetopNone;
        if has_other_clauses {
            return Err(unsupported());
        }
        let [target] = select.target_list.as_slice() else {
            return Err(unsupported());
        };
        let Some(Node::ResTarget(target)) = &target.node else {
            return Err(unsupported());
        };
        let ends_in_star = |nodes: &[pg_query::protobuf::Node]| matches!(nodes.last(), Some(last) if matches!(last.node, Some(Node::AStar(_))));
        let is_star = match target.val.as_ref().and_then(|value| value.node.as_ref()) {
            Some(Node::AStar(_)) => true,
            Some(Node::ColumnRef(column)) => ends_in_star(&column.fields),
            Some(Node::AIndirection(indirection)) => ends_in_star(&indirection.indirection),
            _ => false,
        };
        if is_star {
            return Err(unsupported());
        }
        let mut select = self.translate_select(select)?;
        select.limit = Some(ast::Limit {
            expr: Box::new(ast::Expr::Literal(ast::Literal::Numeric("1".to_string()))),
            offset: None,
        });
        Ok(ast::Expr::Subquery(Box::new(select)))
    }

    /// Translates a stored policy condition to the expression that core applies.
    /// Example: `x IN (SELECT v)` becomes `x = (SELECT v)`.
    pub fn translate_policy_condition(&self, sql: &str) -> Result<ast::Expr, ParseError> {
        let mut condition = selected_value(&format!("SELECT {sql}"))?;
        crate::policy_condition::applied_condition(&mut condition)?;
        self.translate_expr(&condition)
    }

    /// Translates a function call. The typer resolves the name in pg_proc.
    fn translate_func_call(
        &self,
        func_call: &pg_query::protobuf::FuncCall,
    ) -> Result<ast::Expr, ParseError> {
        let name = exact_name(function_name(&func_call.funcname)?);
        if func_call.func_variadic {
            // FIXME(pg-variadic): `ast::Expr::FunctionCall` has no place for `f(VARIADIC arr)`.
            return Err(ParseError::not_supported("a VARIADIC function argument"));
        }
        let filter_over = ast::FunctionTail {
            filter_clause: func_call
                .agg_filter
                .as_ref()
                .map(|filter| self.translate_expr(filter).map(Box::new))
                .transpose()?,
            over_clause: func_call
                .over
                .as_ref()
                .map(|window| self.translate_window_def(window).map(Box::new))
                .transpose()?,
        };
        // With WITHIN GROUP, `f(*)` is `f()`: `mode(*) WITHIN GROUP (ORDER BY x)` runs, and
        // `count(*) WITHIN GROUP (ORDER BY x)` fails with 42809.
        if func_call.agg_star && !func_call.agg_within_group {
            return Ok(ast::Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr: Default::default(),
            });
        }
        let args = func_call
            .args
            .iter()
            .map(|arg| self.translate_expr(arg).map(Box::new))
            .collect::<Result<_, _>>()?;
        let order = self.translate_order_by(&func_call.agg_order)?;
        let (order_by, within_group) = if func_call.agg_within_group {
            (vec![], order)
        } else {
            (order, vec![])
        };
        let call = ast::Expr::FunctionCall {
            name,
            distinctness: func_call
                .agg_distinct
                .then_some(ast::Distinctness::Distinct),
            args,
            order_by,
            within_group,
            filter_over,
            schema_expr: Default::default(),
        };
        // Stored expressions print such a call in SQL syntax again: `EXTRACT(year FROM d)`.
        if func_call.funcformat() == pg_query::protobuf::CoercionForm::CoerceSqlSyntax {
            return Ok(unresolved(ast::Unresolved::SqlSyntaxCall(call)));
        }
        Ok(call)
    }

    /// Translate the WINDOW clause (named window definitions) from a SELECT statement.
    fn translate_window_clause(
        &self,
        window_clause: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::WindowDef>, ParseError> {
        use pg_query::protobuf::node::Node;

        window_clause
            .iter()
            .map(|node| {
                let wd = match &node.node {
                    Some(Node::WindowDef(wd)) => wd,
                    _ => {
                        return Err(ParseError::internal_error(
                            "WINDOW clause: expected WindowDef node",
                        ));
                    }
                };
                let window = self.translate_window_spec(wd)?;
                Ok(ast::WindowDef {
                    name: exact_name(&wd.name),
                    window,
                })
            })
            .collect()
    }

    /// Translate a WindowDef used as an OVER clause on a function call.
    /// If the WindowDef is just a reference to a named window (OVER w),
    /// returns Over::Name. Otherwise returns Over::Window with the full spec.
    fn translate_window_def(
        &self,
        window_def: &pg_query::protobuf::WindowDef,
    ) -> Result<ast::Over, ParseError> {
        // When pg_query parses `OVER window_name`, the WindowDef has:
        // - name = "window_name" (the referenced name)
        // - partition_clause = []
        // - order_clause = []
        // If name is set and there's no inline spec, it's a reference.
        if !window_def.name.is_empty()
            && window_def.partition_clause.is_empty()
            && window_def.order_clause.is_empty()
        {
            return Ok(ast::Over::Name(exact_name(&window_def.name)));
        }

        let window = self.translate_window_spec(window_def)?;
        Ok(ast::Over::Window(window))
    }

    /// Translate a WindowDef protobuf into an ast::Window (shared by both
    /// WINDOW clause definitions and inline OVER specifications).
    fn translate_window_spec(
        &self,
        window_def: &pg_query::protobuf::WindowDef,
    ) -> Result<ast::Window, ParseError> {
        // Base window reference (for window inheritance)
        let base = if !window_def.refname.is_empty() {
            Some(exact_name(&window_def.refname))
        } else {
            None
        };

        // PARTITION BY
        let partition_by: Vec<Box<ast::Expr>> = window_def
            .partition_clause
            .iter()
            .map(|node| Ok(Box::new(self.translate_expr(node)?)))
            .collect::<Result<Vec<_>, ParseError>>()?;

        // ORDER BY
        let order_by = self.translate_order_by(&window_def.order_clause)?;

        // Frame clause from frame_options bitmask
        let frame_clause = self.translate_frame_options(
            window_def.frame_options,
            &window_def.start_offset,
            &window_def.end_offset,
        )?;

        Ok(ast::Window {
            base,
            partition_by,
            order_by,
            frame_clause,
        })
    }

    fn translate_frame_options(
        &self,
        frame_options: i32,
        start_offset: &Option<Box<pg_query::protobuf::Node>>,
        end_offset: &Option<Box<pg_query::protobuf::Node>>,
    ) -> Result<Option<ast::FrameClause>, ParseError> {
        const NONDEFAULT: i32 = 0x00001;
        // RANGE = 0x00002 is the default mode (else branch)
        const ROWS: i32 = 0x00004;
        const GROUPS: i32 = 0x00008;
        const BETWEEN: i32 = 0x00010;
        const START_UNBOUNDED_PRECEDING: i32 = 0x00020;
        const END_UNBOUNDED_FOLLOWING: i32 = 0x00100;
        const START_CURRENT_ROW: i32 = 0x00200;
        const END_CURRENT_ROW: i32 = 0x00400;
        const START_OFFSET_PRECEDING: i32 = 0x00800;
        const END_OFFSET_PRECEDING: i32 = 0x01000;
        const START_OFFSET_FOLLOWING: i32 = 0x02000;
        const END_OFFSET_FOLLOWING: i32 = 0x04000;
        const EXCLUDE_CURRENT_ROW: i32 = 0x08000;
        const EXCLUDE_GROUP: i32 = 0x10000;
        const EXCLUDE_TIES: i32 = 0x20000;

        // If not explicitly specified, use default (no frame clause in AST)
        if frame_options & NONDEFAULT == 0 {
            return Ok(None);
        }

        let mode = if frame_options & ROWS != 0 {
            ast::FrameMode::Rows
        } else if frame_options & GROUPS != 0 {
            ast::FrameMode::Groups
        } else {
            ast::FrameMode::Range
        };

        // The grammar stores the offset of a bound as an expression: the `2` of `2 PRECEDING`.
        let offset = |node: &Option<Box<pg_query::protobuf::Node>>| {
            self.translate_expr(
                node.as_ref()
                    .expect("the grammar gives each offset bound its expression"),
            )
        };
        let start = if frame_options & START_UNBOUNDED_PRECEDING != 0 {
            ast::FrameBound::UnboundedPreceding
        } else if frame_options & START_CURRENT_ROW != 0 {
            ast::FrameBound::CurrentRow
        } else if frame_options & START_OFFSET_PRECEDING != 0 {
            let expr = offset(start_offset)?;
            ast::FrameBound::Preceding(Box::new(expr))
        } else if frame_options & START_OFFSET_FOLLOWING != 0 {
            let expr = offset(start_offset)?;
            ast::FrameBound::Following(Box::new(expr))
        } else {
            ast::FrameBound::UnboundedPreceding
        };

        let end = if frame_options & BETWEEN != 0 {
            let end_bound = if frame_options & END_UNBOUNDED_FOLLOWING != 0 {
                ast::FrameBound::UnboundedFollowing
            } else if frame_options & END_CURRENT_ROW != 0 {
                ast::FrameBound::CurrentRow
            } else if frame_options & END_OFFSET_PRECEDING != 0 {
                let expr = offset(end_offset)?;
                ast::FrameBound::Preceding(Box::new(expr))
            } else if frame_options & END_OFFSET_FOLLOWING != 0 {
                let expr = offset(end_offset)?;
                ast::FrameBound::Following(Box::new(expr))
            } else {
                ast::FrameBound::CurrentRow
            };
            Some(end_bound)
        } else {
            None
        };

        let exclude = if frame_options & EXCLUDE_CURRENT_ROW != 0 {
            Some(ast::FrameExclude::CurrentRow)
        } else if frame_options & EXCLUDE_GROUP != 0 {
            Some(ast::FrameExclude::Group)
        } else if frame_options & EXCLUDE_TIES != 0 {
            Some(ast::FrameExclude::Ties)
        } else {
            None
        };

        Ok(Some(ast::FrameClause {
            mode,
            start,
            end,
            exclude,
        }))
    }

    fn translate_case_expr(
        &self,
        case_expr: &pg_query::protobuf::CaseExpr,
    ) -> Result<ast::Expr, ParseError> {
        // Translate optional base expression (CASE <expr> WHEN ...)
        let base = if let Some(arg) = &case_expr.arg {
            Some(Box::new(self.translate_expr(arg)?))
        } else {
            None
        };

        // Translate WHEN/THEN pairs
        let mut when_then_pairs = Vec::new();
        for arg in &case_expr.args {
            match &arg.node {
                Some(pg_query::protobuf::node::Node::CaseWhen(case_when)) => {
                    let when_expr = if let Some(expr) = &case_when.expr {
                        Box::new(self.translate_expr(expr)?)
                    } else {
                        return Err(ParseError::internal_error(
                            "CASE WHEN missing condition".to_string(),
                        ));
                    };
                    let then_expr = if let Some(result) = &case_when.result {
                        Box::new(self.translate_expr(result)?)
                    } else {
                        return Err(ParseError::internal_error(
                            "CASE WHEN missing THEN result".to_string(),
                        ));
                    };
                    when_then_pairs.push((when_expr, then_expr));
                }
                _ => {
                    return Err(ParseError::internal_error(
                        "Expected CaseWhen node in CASE expression".to_string(),
                    ));
                }
            }
        }

        // Translate optional ELSE expression
        let else_expr = if let Some(defresult) = &case_expr.defresult {
            Some(Box::new(self.translate_expr(defresult)?))
        } else {
            None
        };

        Ok(ast::Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        })
    }

    fn translate_group_by(
        &self,
        group_clause: &[pg_query::protobuf::Node],
        having_clause: &Option<Box<pg_query::protobuf::Node>>,
    ) -> Result<Option<GroupBy>, ParseError> {
        if group_clause.is_empty() && having_clause.is_none() {
            return Ok(None);
        }

        let mut exprs: Vec<Box<ast::Expr>> = Vec::new();
        for node in group_clause {
            self.translate_group_by_item(node, &mut exprs)?;
        }

        let having = if let Some(having_node) = having_clause {
            Some(Box::new(self.translate_expr(having_node)?))
        } else {
            None
        };

        Ok(Some(GroupBy { exprs, having }))
    }

    /// Adds the expressions of one GROUP BY item. `GROUP BY (a, b)` groups by `a` and by `b`,
    /// not by a row value.
    fn translate_group_by_item(
        &self,
        node: &pg_query::protobuf::Node,
        exprs: &mut impl Extend<Box<ast::Expr>>,
    ) -> Result<(), ParseError> {
        if let Some(pg_query::protobuf::node::Node::RowExpr(row)) = &node.node {
            if row.row_format == pg_query::protobuf::CoercionForm::CoerceImplicitCast as i32 {
                for arg in &row.args {
                    self.translate_group_by_item(arg, exprs)?;
                }
                return Ok(());
            }
        }
        exprs.extend([Box::new(self.translate_expr(node)?)]);
        Ok(())
    }

    fn translate_sublink(
        &self,
        sub_link: &pg_query::protobuf::SubLink,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::SubLinkType;

        let subselect_node = sub_link
            .subselect
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("SubLink missing subselect".to_string()))?;
        let select_stmt = match &subselect_node.node {
            Some(pg_query::protobuf::node::Node::SelectStmt(s)) => s,
            _ => {
                return Err(ParseError::internal_error(
                    "SubLink subselect is not a SelectStmt".to_string(),
                ));
            }
        };
        let test_expr = || {
            let test = sub_link
                .testexpr
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("SubLink missing testexpr"))?;
            self.translate_operand(test)
        };
        match sub_link.sub_link_type() {
            SubLinkType::ExistsSublink => Ok(ast::Expr::Exists(Box::new(
                self.translate_exists_subquery(select_stmt)?,
            ))),
            SubLinkType::ExprSublink => Ok(ast::Expr::Subquery(Box::new(
                self.translate_select(select_stmt)?,
            ))),
            SubLinkType::ArraySublink => Ok(unresolved(ast::Unresolved::ArraySubLink(Box::new(
                self.translate_select(select_stmt)?,
            )))),
            // `x IN (subquery)` has no operator name. It means `x = ANY (subquery)`.
            SubLinkType::AnySublink
                if sub_link.oper_name.is_empty()
                    || operator_name(&sub_link.oper_name)?
                        == ast::OperatorName::unqualified("=") =>
            {
                Ok(ast::Expr::InSelect {
                    lhs: Box::new(test_expr()?),
                    not: false,
                    rhs: Box::new(self.translate_select(select_stmt)?),
                })
            }
            SubLinkType::AnySublink | SubLinkType::AllSublink => {
                Ok(unresolved(ast::Unresolved::Quantified {
                    name: operator_name(&sub_link.oper_name)?,
                    all: sub_link.sub_link_type() == SubLinkType::AllSublink,
                    left: test_expr()?,
                    right: ast::Expr::Subquery(Box::new(self.translate_select(select_stmt)?)),
                }))
            }
            other => Err(ParseError::internal_error(format!(
                "unexpected SubLink type {other:?}"
            ))),
        }
    }

    /// EXISTS only checks whether its subquery returns a row, and PostgreSQL
    /// lets that subquery select no columns: `EXISTS (SELECT FROM t)`. A Turso
    /// SELECT needs a column, so such a subquery selects the constant 1.
    fn translate_exists_subquery(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<ast::Select, ParseError> {
        use pg_query::protobuf::{a_const, node::Node, AConst, Integer, ResTarget};

        if !select.target_list.is_empty()
            || !select.values_lists.is_empty()
            || is_set_operation(select)
        {
            return self.translate_select(select);
        }
        reject_positions_in_empty_select_list(select)?;
        let one = AConst {
            val: Some(a_const::Val::Ival(Integer { ival: 1 })),
            ..Default::default()
        };
        let target = ResTarget {
            val: Some(Box::new(pg_query::protobuf::Node {
                node: Some(Node::AConst(one)),
            })),
            ..Default::default()
        };
        let mut select = select.clone();
        select.target_list.push(pg_query::protobuf::Node {
            node: Some(Node::ResTarget(Box::new(target))),
        });
        self.translate_select(&select)
    }

    fn translate_with_clause(
        &self,
        with_clause: &Option<pg_query::protobuf::WithClause>,
    ) -> Result<Option<ast::With>, ParseError> {
        use pg_query::protobuf::node::Node;

        let with_clause = match with_clause {
            Some(w) => w,
            None => return Ok(None),
        };

        let cte_nodes = with_clause
            .ctes
            .iter()
            .map(|cte_node| match &cte_node.node {
                Some(Node::CommonTableExpr(cte)) => Ok(cte.as_ref()),
                _ => Err(ParseError::internal_error(
                    "Expected CommonTableExpr in WITH clause",
                )),
            })
            .collect::<Result<Vec<_>, ParseError>>()?;
        // PostgreSQL checks CTE names and recursive query shapes first, also for an unused CTE.
        for (index, cte) in cte_nodes.iter().enumerate() {
            if cte_nodes[..index]
                .iter()
                .any(|earlier| earlier.ctename == cte.ctename)
            {
                return Err(ParseError::sqlstate(
                    ERRCODE_DUPLICATE_ALIAS,
                    format!(
                        "WITH query name \"{}\" specified more than once",
                        cte.ctename
                    ),
                ));
            }
        }
        if with_clause.recursive {
            let recursive = crate::recursion::check_recursive_with(&cte_nodes)?;
            for (cte, recursive) in cte_nodes.iter().zip(recursive) {
                if recursive {
                    check_engine_runs_recursive_term(cte)?;
                }
            }
        }

        let mut ctes = Vec::new();
        for cte in cte_nodes {
            let tbl_name = exact_name(&cte.ctename);

            // PostgreSQL evaluates SEARCH/CYCLE by adding computed columns to
            // the recursion; silently dropping them would change results (and
            // a CYCLE clause is often what makes the query terminate at all).
            if cte.search_clause.is_some() {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "SEARCH clause on a common table expression is not supported",
                ));
            }
            if cte.cycle_clause.is_some() {
                return Err(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "CYCLE clause on a common table expression is not supported",
                ));
            }

            // Translate column aliases if specified
            let columns: Vec<ast::IndexedColumn> = cte
                .aliascolnames
                .iter()
                .filter_map(|n| match &n.node {
                    Some(Node::String(s)) => Some(ast::IndexedColumn {
                        col_name: exact_name(&s.sval),
                        collation_name: None,
                        order: None,
                    }),
                    _ => None,
                })
                .collect();

            // Translate the CTE query
            let cte_query = cte
                .ctequery
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("CTE missing query body"))?;
            let select = match &cte_query.node {
                Some(Node::SelectStmt(select_stmt)) => self.translate_select(select_stmt)?,
                _ => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_FEATURE_NOT_SUPPORTED,
                        "CTE query is not a SELECT statement",
                    ));
                }
            };

            let materialized = match cte.ctematerialized() {
                pg_query::protobuf::CteMaterialize::Default
                | pg_query::protobuf::CteMaterialize::CtematerializeUndefined => {
                    ast::Materialized::Any
                }
                pg_query::protobuf::CteMaterialize::Always => ast::Materialized::Yes,
                pg_query::protobuf::CteMaterialize::Never => ast::Materialized::No,
            };

            ctes.push(ast::CommonTableExpr {
                tbl_name,
                columns,
                materialized,
                select,
            });
        }

        Ok(Some(ast::With {
            recursive: with_clause.recursive,
            ctes,
        }))
    }

    fn translate_select_limit(
        &self,
        select: &pg_query::protobuf::SelectStmt,
    ) -> Result<Option<ast::Limit>, ParseError> {
        if select.limit_option() == pg_query::protobuf::LimitOption::WithTies {
            return Err(ParseError::not_supported("FETCH FIRST ... WITH TIES")
                .with_hint("Filter on rank() OVER (ORDER BY ...) <= n in a subquery, using the query's ORDER BY in OVER."));
        }
        self.translate_limit(&select.limit_count, &select.limit_offset)
    }

    /// LIMIT and OFFSET, each as the statement writes it.
    fn translate_limit(
        &self,
        limit_count: &Option<Box<pg_query::protobuf::Node>>,
        limit_offset: &Option<Box<pg_query::protobuf::Node>>,
    ) -> Result<Option<ast::Limit>, ParseError> {
        let translate = |node: &Option<Box<pg_query::protobuf::Node>>| {
            node.as_ref()
                .map(|node| self.translate_expr(node).map(Box::new))
                .transpose()
        };
        Ok(match (translate(limit_count)?, translate(limit_offset)?) {
            (None, None) => None,
            (Some(expr), offset) => Some(ast::Limit { expr, offset }),
            // OFFSET without LIMIT. `ast::Limit` needs a count, and a NULL count limits nothing
            // (PostgreSQL writes LIMIT ALL the same way).
            (None, offset) => Some(ast::Limit {
                expr: Box::new(ast::Expr::Literal(ast::Literal::Null)),
                offset,
            }),
        })
    }

    /// `from_clause` is the FROM clause of an UPDATE, whose tables RETURNING can
    /// name. It is empty for other statements.
    fn translate_returning(
        &self,
        returning_clause: Option<&pg_query::protobuf::ReturningClause>,
        target: &pg_query::protobuf::RangeVar,
        from_clause: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::ResultColumn>, ParseError> {
        let Some(returning_clause) = returning_clause else {
            return Ok(vec![]);
        };
        if !returning_clause.options.is_empty() {
            return Err(ParseError::not_supported(
                "RETURNING with OLD or NEW aliases",
            ));
        }
        let returning_list = &returning_clause.exprs;
        if returning_list.is_empty() {
            return Ok(vec![]);
        }
        let target_qualifiers: &[&str] = match target.alias.as_ref() {
            Some(alias) if !alias.aliasname.is_empty() => &[&alias.aliasname],
            _ if target.schemaname.is_empty() => &[&target.relname],
            _ => &[&target.relname, &target.schemaname],
        };
        let mut columns = Vec::with_capacity(returning_list.len());
        for node in returning_list {
            if names_old_or_new_row(node, target_qualifiers) {
                return Err(ParseError::not_supported(
                    "old or new as a row name in RETURNING",
                ));
            }
            if is_star_qualified_by(node, target_qualifiers) {
                columns.push(ast::ResultColumn::Star);
                continue;
            }
            if let Some(error) = star_qualified_by_other_table(node, target, from_clause) {
                return Err(error);
            }
            columns.extend(self.translate_target_list(std::slice::from_ref(node))?);
        }
        Ok(columns)
    }

    fn translate_on_conflict(
        &self,
        on_conflict: &Option<Box<pg_query::protobuf::OnConflictClause>>,
    ) -> Result<Option<Box<ast::Upsert>>, ParseError> {
        use pg_query::protobuf::node::Node;
        use pg_query::protobuf::OnConflictAction;

        let clause = match on_conflict {
            Some(c) => c,
            None => return Ok(None),
        };

        let action = OnConflictAction::try_from(clause.action)
            .map_err(|_| ParseError::internal_error("Invalid ON CONFLICT action"))?;

        let do_clause = match action {
            OnConflictAction::OnconflictNothing => ast::UpsertDo::Nothing,
            OnConflictAction::OnconflictUpdate => {
                // Translate SET assignments from target_list
                let mut sets = Vec::new();
                for target_node in &clause.target_list {
                    match &target_node.node {
                        Some(Node::ResTarget(res_target)) => {
                            if !res_target.indirection.is_empty() {
                                return Err(ParseError::not_supported(
                                    "ON CONFLICT DO UPDATE of an array element or composite field",
                                ));
                            }
                            let val = res_target.val.as_ref().ok_or_else(|| {
                                ParseError::internal_error("ON CONFLICT SET missing value")
                            })?;
                            self.push_set(&mut sets, exact_name(&res_target.name), val)?;
                        }
                        _ => {
                            return Err(ParseError::internal_error(
                                "Unexpected node in ON CONFLICT SET",
                            ));
                        }
                    }
                }

                reject_duplicate_columns(
                    sets.iter()
                        .flat_map(|s| s.col_names.iter().map(|n| n.as_str())),
                    "ON CONFLICT DO UPDATE",
                    ERRCODE_SYNTAX_ERROR,
                )?;
                let where_clause = if let Some(wc) = &clause.where_clause {
                    Some(Box::new(self.translate_expr(wc)?))
                } else {
                    None
                };

                ast::UpsertDo::Set { sets, where_clause }
            }
            other => unreachable!("the grammar gives no ON CONFLICT action {other:?}"),
        };

        // Translate conflict target (the columns in ON CONFLICT (col1, col2))
        let index = if let Some(infer) = &clause.infer {
            if !infer.conname.is_empty() {
                return Err(ParseError::not_supported("ON CONFLICT ON CONSTRAINT")
                    .with_hint("Name the constraint's columns instead: ON CONFLICT (col, ...)."));
            }
            if !infer.index_elems.is_empty() {
                let targets: Vec<ast::SortedColumn> = infer
                    .index_elems
                    .iter()
                    .map(|elem| match &elem.node {
                        Some(Node::IndexElem(idx_elem)) => {
                            // PostgreSQL refuses an order before it reads the element.
                            if idx_elem.ordering
                                != pg_query::protobuf::SortByDir::SortbyDefault as i32
                            {
                                return Err(ParseError::sqlstate(
                                    ERRCODE_INVALID_COLUMN_REFERENCE,
                                    "ASC/DESC is not allowed in ON CONFLICT clause",
                                ));
                            }
                            if idx_elem.nulls_ordering
                                != pg_query::protobuf::SortByNulls::SortbyNullsDefault as i32
                            {
                                return Err(ParseError::sqlstate(
                                    ERRCODE_INVALID_COLUMN_REFERENCE,
                                    "NULLS FIRST/LAST is not allowed in ON CONFLICT clause",
                                ));
                            }
                            reject_index_elem_clauses(idx_elem, "an ON CONFLICT target")?;
                            if idx_elem.name.is_empty() {
                                return Err(ParseError::not_supported(
                                    "an expression in an ON CONFLICT target",
                                ));
                            }
                            // FIXME(pg-catalog): PostgreSQL matches the index key's collation.
                            // The index key collations in the catalog replace this refusal.
                            if !idx_elem.collation.is_empty() {
                                return Err(ParseError::not_supported(
                                    "a COLLATE in an ON CONFLICT target",
                                ));
                            }
                            Ok(ast::SortedColumn {
                                expr: Box::new(ast::Expr::Id(exact_name(&idx_elem.name))),
                                order: None,
                                nulls: None,
                            })
                        }
                        _ => Err(ParseError::internal_error(
                            "ON CONFLICT: unexpected conflict target",
                        )),
                    })
                    .collect::<Result<_, _>>()?;

                let where_clause = if let Some(wc) = &infer.where_clause {
                    Some(Box::new(self.translate_expr(wc)?))
                } else {
                    None
                };

                Some(ast::UpsertIndex {
                    targets,
                    where_clause,
                })
            } else {
                None
            }
        } else {
            None
        };

        Ok(Some(Box::new(ast::Upsert {
            index,
            do_clause,
            next: None,
        })))
    }

    /// Adds the assignment of `val` to `col_name` to the SET clause `sets`.
    /// PostgreSQL splits `SET (a, b) = source` into one target per column, each
    /// holding a `MultiAssignRef` with the column's position in the list.
    fn push_set(
        &self,
        sets: &mut Vec<ast::Set>,
        col_name: ast::Name,
        val: &pg_query::protobuf::Node,
    ) -> Result<(), ParseError> {
        use pg_query::protobuf::node::Node;

        reject_row_id_name(col_name.as_str())?;
        let Some(Node::MultiAssignRef(multi_assign)) = &val.node else {
            let mut expr = self.translate_expr(val)?;
            // `SET a = (SELECT ..)` takes one value, as `SET (a) = ROW((SELECT ..))` does.
            // Without the parentheses, the subquery gives the values of a column list.
            if matches!(expr, ast::Expr::Subquery(_)) {
                expr = ast::Expr::Parenthesized(vec![Box::new(expr)]);
            }
            sets.push(ast::Set {
                col_names: vec![col_name],
                expr: Box::new(expr),
            });
            return Ok(());
        };
        if multi_assign.colno > 1 {
            let set = sets
                .last_mut()
                .filter(|set| set.col_names.len() as i32 + 1 == multi_assign.colno)
                .ok_or_else(|| ParseError::internal_error("MultiAssignRef column out of order"))?;
            set.col_names.push(col_name);
            return Ok(());
        }
        let source = multi_assign
            .source
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("MultiAssignRef missing source"))?;
        let expr = match &source.node {
            Some(Node::RowExpr(row)) => match row.args.as_slice() {
                // `SET (a) = ROW(DEFAULT)` sets the default, as `SET a = DEFAULT` does.
                // `SET (a, b) = ROW(DEFAULT)` fails later, where the values are counted.
                [value] if matches!(value.node, Some(Node::SetToDefault(_))) => ast::Expr::Default,
                _ => self.translate_row(row)?,
            },
            Some(Node::SubLink(_)) => self.translate_expr(source)?,
            _ => return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression",
            )),
        };
        sets.push(ast::Set {
            col_names: vec![col_name],
            expr: Box::new(expr),
        });
        Ok(())
    }

    fn translate_row(&self, row: &pg_query::protobuf::RowExpr) -> Result<ast::Expr, ParseError> {
        let values = row
            .args
            .iter()
            .map(|arg| {
                refuse_star_to_expand(arg, "a row constructor")?;
                self.translate_expr(arg).map(Box::new)
            })
            .collect::<Result<_, _>>()?;
        Ok(ast::Expr::Parenthesized(values))
    }

    /// The ORDER BY of a SELECT, where a constant must be an integer that is a position in
    /// the select list.
    fn translate_select_order_by(
        &self,
        sort_clause: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::SortedColumn>, ParseError> {
        let sort_exprs = sort_clause.iter().filter_map(|node| match &node.node {
            Some(pg_query::protobuf::node::Node::SortBy(sort_by)) => sort_by.node.as_deref(),
            _ => None,
        });
        Self::reject_constant_that_is_not_a_position(sort_exprs, "ORDER BY")?;
        self.translate_order_by(sort_clause)
    }

    fn reject_constant_that_is_not_a_position<'a>(
        exprs: impl IntoIterator<Item = &'a pg_query::protobuf::Node>,
        clause: &str,
    ) -> Result<(), ParseError> {
        use pg_query::protobuf::{a_const::Val, node::Node};

        for expr in exprs {
            match &expr.node {
                Some(Node::AConst(constant)) if !matches!(constant.val, Some(Val::Ival(_))) => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_SYNTAX_ERROR,
                        format!("non-integer constant in {clause}"),
                    ));
                }
                Some(Node::AConst(_)) => {}
                _ if Self::is_integer_constant_with_sign_or_collation(expr) => {
                    return Err(ParseError::not_supported(format!(
                        "an integer constant with a sign or a COLLATE in {clause}"
                    )));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Whether the expression is an integer constant under unary `+`, unary `-` or COLLATE,
    /// such as `+1`. The engine would read it as a position in the select list.
    fn is_integer_constant_with_sign_or_collation(expr: &pg_query::protobuf::Node) -> bool {
        use pg_query::protobuf::{a_const::Val, node::Node, AExprKind};

        match &expr.node {
            Some(Node::AConst(constant)) => matches!(constant.val, Some(Val::Ival(_))),
            Some(Node::CollateClause(collate)) => collate
                .arg
                .as_deref()
                .is_some_and(Self::is_integer_constant_with_sign_or_collation),
            Some(Node::AExpr(a_expr)) => {
                let is_sign = a_expr.kind() == AExprKind::AexprOp
                    && a_expr.lexpr.is_none()
                    && matches!(
                        a_expr.name.as_slice(),
                        [pg_query::protobuf::Node {
                            node: Some(Node::String(name)),
                        }] if name.sval == "+" || name.sval == "-"
                    );
                is_sign
                    && a_expr
                        .rexpr
                        .as_deref()
                        .is_some_and(Self::is_integer_constant_with_sign_or_collation)
            }
            _ => false,
        }
    }

    fn translate_order_by(
        &self,
        sort_clause: &[pg_query::protobuf::Node],
    ) -> Result<Vec<ast::SortedColumn>, ParseError> {
        let mut sorted_columns = Vec::new();
        for node in sort_clause {
            match &node.node {
                Some(pg_query::protobuf::node::Node::SortBy(sort_by)) => {
                    let expr = if let Some(ref sort_node) = sort_by.node {
                        Box::new(self.translate_expr(sort_node)?)
                    } else {
                        return Err(ParseError::internal_error(
                            "Missing sort expression".to_string(),
                        ));
                    };

                    let order = match pg_query::protobuf::SortByDir::try_from(sort_by.sortby_dir) {
                        Ok(pg_query::protobuf::SortByDir::SortbyAsc) => Some(ast::SortOrder::Asc),
                        Ok(pg_query::protobuf::SortByDir::SortbyDesc) => Some(ast::SortOrder::Desc),
                        Ok(pg_query::protobuf::SortByDir::SortbyUsing) => {
                            // FIXME(pg-catalog): `ORDER BY x USING op` needs the btree family of
                            // `op` (pg_amop). A sort key with the operator name replaces this.
                            return Err(ParseError::not_supported("ORDER BY ... USING operator"));
                        }
                        _ => None, // Default or undefined
                    };

                    let nulls = Self::translate_nulls_order(sort_by.sortby_nulls, order);
                    sorted_columns.push(ast::SortedColumn { expr, order, nulls });
                }
                other => unreachable!("the grammar gives no ORDER BY item {other:?}"),
            }
        }
        Ok(sorted_columns)
    }

    /// The NULL order of a sort key. A key written without NULLS FIRST or NULLS LAST gets
    /// PostgreSQL's default: NULLs last for ASC and first for DESC.
    fn translate_nulls_order(nulls: i32, order: Option<ast::SortOrder>) -> Option<ast::NullsOrder> {
        match pg_query::protobuf::SortByNulls::try_from(nulls) {
            Ok(pg_query::protobuf::SortByNulls::SortbyNullsFirst) => Some(ast::NullsOrder::First),
            Ok(pg_query::protobuf::SortByNulls::SortbyNullsLast) => Some(ast::NullsOrder::Last),
            _ => Some(Self::postgres_default_nulls_order(
                order.unwrap_or(ast::SortOrder::Asc),
            )),
        }
    }

    /// PostgreSQL's NULL order for an index column without NULLS FIRST or NULLS LAST: NULLs
    /// last for ASC and first for DESC.
    pub fn postgres_default_nulls_order(order: ast::SortOrder) -> ast::NullsOrder {
        match order {
            ast::SortOrder::Asc => ast::NullsOrder::Last,
            ast::SortOrder::Desc => ast::NullsOrder::First,
        }
    }

    fn translate_bool_expr(
        &self,
        bool_expr: &pg_query::protobuf::BoolExpr,
    ) -> Result<ast::Expr, ParseError> {
        use pg_query::protobuf::BoolExprType;

        if bool_expr.args.is_empty() {
            return Err(ParseError::internal_error(
                "BoolExpr must have at least 1 argument".to_string(),
            ));
        }

        match &bool_expr.boolop() {
            BoolExprType::NotExpr => {
                if bool_expr.args.len() != 1 {
                    return Err(ParseError::internal_error(
                        "NOT expression must have exactly 1 argument".to_string(),
                    ));
                }
                let operand = Box::new(self.translate_operand(&bool_expr.args[0])?);
                Ok(ast::Expr::Unary(ast::UnaryOperator::Not, operand))
            }
            BoolExprType::AndExpr => {
                if bool_expr.args.len() < 2 {
                    return Err(ParseError::internal_error(
                        "AND expression must have at least 2 arguments".to_string(),
                    ));
                }
                let mut result = self.translate_operand(&bool_expr.args[0])?;
                for arg in &bool_expr.args[1..] {
                    let right = self.translate_operand(arg)?;
                    result =
                        ast::Expr::Binary(Box::new(result), ast::Operator::And, Box::new(right));
                }
                Ok(result)
            }
            BoolExprType::OrExpr => {
                if bool_expr.args.len() < 2 {
                    return Err(ParseError::internal_error(
                        "OR expression must have at least 2 arguments".to_string(),
                    ));
                }
                let mut result = self.translate_operand(&bool_expr.args[0])?;
                for arg in &bool_expr.args[1..] {
                    let right = self.translate_operand(arg)?;
                    result =
                        ast::Expr::Binary(Box::new(result), ast::Operator::Or, Box::new(right));
                }
                Ok(result)
            }
            other => unreachable!("the grammar gives no boolean expression {other:?}"),
        }
    }

    /// An operand of an operator or test, in parentheses when it is itself an operator or test.
    /// Without them, `(1+2)*3` in a stored DEFAULT would print as `1 + 2 * 3`.
    fn translate_operand(&self, node: &pg_query::protobuf::Node) -> Result<ast::Expr, ParseError> {
        let expr = self.translate_expr(node)?;
        let is_written_without_brackets = match &expr {
            ast::Expr::Binary(..)
            | ast::Expr::Unary(..)
            | ast::Expr::Between { .. }
            | ast::Expr::IsNull(_)
            | ast::Expr::NotNull(_)
            | ast::Expr::InList { .. }
            | ast::Expr::InSelect { .. }
            | ast::Expr::Collate(..) => true,
            ast::Expr::Unresolved(unresolved) => matches!(
                **unresolved,
                ast::Unresolved::Operator { .. }
                    | ast::Unresolved::Quantified { .. }
                    | ast::Unresolved::BooleanTest { .. }
                    | ast::Unresolved::BetweenSymmetric { .. }
            ),
            _ => false,
        };
        Ok(if is_written_without_brackets {
            ast::Expr::Parenthesized(vec![Box::new(expr)])
        } else {
            expr
        })
    }

    fn translate_create_sequence(
        &self,
        seq: &pg_query::protobuf::CreateSeqStmt,
    ) -> Result<ast::Stmt, ParseError> {
        let relation = seq
            .sequence
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("CREATE SEQUENCE missing name"))?;
        let seq_name = self.qualified_name_from_range_var(relation)?;
        reject_temporary(relation, "CREATE TEMPORARY SEQUENCE")?;

        let options = SequenceOptions::new(&seq.options, None)?;
        Ok(ast::Stmt::CreateSequence {
            if_not_exists: seq.if_not_exists,
            seq_name,
            start: options.start,
            increment: options.increment,
            min_value: options.min_value,
            max_value: options.max_value,
            cycle: options.cycle,
            data_type: Some(
                options
                    .other_schema_type
                    .unwrap_or_else(|| options.data_type.ast_type()),
            ),
        })
    }
}

fn alias_column_names(alias: &pg_query::protobuf::Alias) -> Result<Vec<String>, ParseError> {
    alias
        .colnames
        .iter()
        .map(|n| match &n.node {
            Some(pg_query::protobuf::node::Node::String(s)) => Ok(s.sval.clone()),
            _ => Err(ParseError::internal_error("invalid column alias")),
        })
        .collect()
}

fn rename_result_columns(
    select: &mut ast::Select,
    alias: &str,
    mut names: Vec<String>,
) -> Result<(), ParseError> {
    if names.is_empty() {
        return Ok(());
    }
    if let Some(columns) = result_column_names(select) {
        if names.len() > columns.len() {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_COLUMN_REFERENCE,
                format!(
                    "table \"{alias}\" has {} columns available but {} columns specified",
                    columns.len(),
                    names.len()
                ),
            ));
        }
        for column in columns.into_iter().skip(names.len()) {
            names.push(column.ok_or_else(|| {
                ParseError::sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED,
                    "a column alias list shorter than the subquery's unnamed columns is not supported",
                )
            })?);
        }
    }
    let words: Vec<String> = select
        .to_string()
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .map(str::to_lowercase)
        .collect();
    let cte_name = std::iter::once(alias.to_string())
        .chain((0..).map(|i| format!("__column_alias_list_{i}")))
        .find(|name| !words.contains(&name.to_lowercase()))
        .expect("an unused name exists");
    let inner = std::mem::replace(
        select,
        ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Values(vec![]),
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        },
    );
    *select = ast::Select {
        with: Some(ast::With {
            recursive: false,
            ctes: vec![ast::CommonTableExpr {
                tbl_name: exact_name(&cte_name),
                columns: names
                    .iter()
                    .map(|name| ast::IndexedColumn {
                        col_name: exact_name(name),
                        collation_name: None,
                        order: None,
                    })
                    .collect(),
                materialized: ast::Materialized::Any,
                select: inner,
            }],
        }),
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Star],
                from: Some(ast::FromClause {
                    select: Box::new(ast::SelectTable::Table(
                        ast::QualifiedName::single(exact_name(&cte_name)),
                        None,
                        None,
                    )),
                    joins: vec![],
                }),
                where_clause: None,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    };
    Ok(())
}

fn result_column_names(select: &ast::Select) -> Option<Vec<Option<String>>> {
    match &select.body.select {
        ast::OneSelect::Values(rows) => Some(
            (1..=rows.first()?.len())
                .map(|i| Some(format!("column{i}")))
                .collect(),
        ),
        ast::OneSelect::Select { columns, .. } => columns
            .iter()
            .map(|column| match column {
                ast::ResultColumn::Expr(
                    _,
                    Some(
                        ast::As::As(name)
                        | ast::As::Elided(name)
                        | ast::As::ImplicitColumnName(name),
                    ),
                ) => Some(Some(name.as_str().to_string())),
                ast::ResultColumn::Expr(expr, None) => Some(match expr.as_ref() {
                    ast::Expr::Id(name) | ast::Expr::Qualified(_, name) => {
                        Some(name.as_str().to_string())
                    }
                    _ => None,
                }),
                _ => None,
            })
            .collect(),
    }
}

/// The column that the expression of the CHECK constraint `constraint` names,
/// if the expression names exactly one column. PostgreSQL puts that column in
/// the name that it chooses for a CHECK constraint without a name.
fn check_constraint_column(constraint: &pg_query::protobuf::Constraint) -> Option<String> {
    let mut columns = Vec::new();
    if let Some(node) = constraint
        .raw_expr
        .as_ref()
        .and_then(|expr| expr.node.as_ref())
    {
        for (node, _, _, _) in node.nodes() {
            if let NodeRef::ColumnRef(column) = node {
                if let Some(name) = last_string(&column.fields) {
                    if !columns.contains(&name) {
                        columns.push(name);
                    }
                }
            }
        }
    }
    if columns.len() == 1 {
        columns.pop()
    } else {
        None
    }
}

fn join_keeps_unmatched_right_rows(join: &ast::JoinedSelectTable) -> bool {
    matches!(
        join.operator,
        ast::JoinOperator::TypedJoin(Some(join_type)) if join_type.contains(ast::JoinType::RIGHT)
    )
}

/// The integer type of a sequence, which gives the range of its values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SequenceDataType {
    Smallint,
    Integer,
    #[default]
    Bigint,
}

impl SequenceDataType {
    /// The sequence type of a pg_type name.
    // FIXME(pg-catalog): compares names, not pg_type oids. A pg_type lookup replaces this.
    fn of_name(name: &str) -> Option<Self> {
        match name {
            "int2" => Some(Self::Smallint),
            "int4" => Some(Self::Integer),
            "int8" => Some(Self::Bigint),
            _ => None,
        }
    }

    /// The sequence type of an identity column of type `ty`.
    fn of_type(ty: &ast::Type) -> Option<Self> {
        if ty.size.is_some() || ty.array_dimensions > 0 {
            return None;
        }
        match ty.namespace.as_deref() {
            None => Self::of_name(&ty.name),
            Some(schema) if is_pg_catalog(schema) => Self::of_name(&ty.name),
            // A type of another schema is not one of the three integer types.
            Some(_) => None,
        }
    }

    /// The name that PostgreSQL gives the type, which is how `AS` writes it.
    fn name(self) -> &'static str {
        match self {
            Self::Smallint => "smallint",
            Self::Integer => "integer",
            Self::Bigint => "bigint",
        }
    }

    /// The sequence's integer type, named as in pg_type: `int2`, `int4` or `int8`.
    fn ast_type(self) -> ast::Type {
        let name = match self {
            Self::Smallint => "int2",
            Self::Integer => "int4",
            Self::Bigint => "int8",
        };
        ast::Type {
            namespace: None,
            name: name.to_string(),
            size: None,
            array_dimensions: 0,
        }
    }

    /// The smallest and the largest value of the type.
    fn range(self) -> (i64, i64) {
        match self {
            Self::Smallint => (i64::from(i16::MIN), i64::from(i16::MAX)),
            Self::Integer => (i64::from(i32::MIN), i64::from(i32::MAX)),
            Self::Bigint => (i64::MIN, i64::MAX),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SequenceOptions {
    data_type: SequenceDataType,
    /// The `AS` type when it names a schema other than pg_catalog. It is not one of the three
    /// integer types, so the catalog looks it up and refuses it, as PostgreSQL does.
    other_schema_type: Option<ast::Type>,
    start: Option<i64>,
    increment: Option<i64>,
    min_value: Option<i64>,
    max_value: Option<i64>,
    cycle: bool,
}

impl SequenceOptions {
    /// The options of a sequence of the type `data_type`, or of the type an `AS`
    /// option names.
    pub fn new(
        options: &[pg_query::protobuf::Node],
        data_type: Option<SequenceDataType>,
    ) -> Result<Self, ParseError> {
        let mut start = None;
        let mut increment = None;
        let mut min_value = None;
        let mut max_value = None;
        let mut cycle = false;

        let mut seen = std::collections::HashSet::new();
        let mut as_type_name = None;
        let mut cache = None;
        for opt_node in options {
            if let Some(pg_query::protobuf::node::Node::DefElem(elem)) = &opt_node.node {
                if matches!(
                    elem.defname.as_str(),
                    "start" | "increment" | "minvalue" | "maxvalue"
                ) && elem.arg.is_some()
                    && extract_def_elem_int(elem).is_none()
                {
                    return Err(ParseError::not_supported(format!(
                        "this {} value in CREATE SEQUENCE",
                        elem.defname.to_uppercase()
                    )));
                }
                let is_repeated = !seen.insert(elem.defname.as_str())
                    || (elem.defname == "as" && data_type.is_some());
                if is_repeated {
                    return Err(ParseError::conflicting_options());
                }
                match elem.defname.as_str() {
                    "as" => {
                        let Some(pg_query::protobuf::node::Node::TypeName(tn)) =
                            elem.arg.as_ref().and_then(|n| n.node.as_ref())
                        else {
                            return Err(ParseError::internal_error(
                                "CREATE SEQUENCE AS: missing type",
                            ));
                        };
                        as_type_name = Some(tn);
                    }
                    "start" => {
                        start = extract_def_elem_int(elem);
                    }
                    "increment" => {
                        increment = extract_def_elem_int(elem);
                    }
                    "minvalue" => {
                        min_value = extract_def_elem_int(elem);
                    }
                    "maxvalue" => {
                        max_value = extract_def_elem_int(elem);
                    }
                    "cycle" => {
                        // pg_query emits Boolean(true) for CYCLE, Boolean(false) for NO CYCLE
                        cycle = extract_def_elem_bool(elem);
                    }
                    "cache" => {
                        cache = Some(extract_def_elem_int(elem));
                    }
                    "owned_by"
                        if matches!(
                            elem.arg.as_ref().and_then(|n| n.node.as_ref()),
                            Some(pg_query::protobuf::node::Node::List(l))
                                if extract_key_columns(&l.items).is_ok_and(|n| n == ["none"])
                        ) => {}
                    other => {
                        let error = ParseError::not_supported(format!(
                            "CREATE SEQUENCE option {}",
                            other.to_uppercase().replace('_', " ")
                        ));
                        return Err(if other == "owned_by" {
                            error.with_hint(
                                "Create the sequence, then run ALTER SEQUENCE ... OWNED BY.",
                            )
                        } else {
                            error
                        });
                    }
                }
            } else {
                return Err(ParseError::internal_error(
                    "CREATE SEQUENCE: unexpected option node",
                ));
            }
        }

        // The type of an identity column, or an `AS` type, narrows the default
        // bound in the sequence's direction, and bounds the values that the
        // statement gives. Without a type the range is that of bigint.
        let mut other_schema_type = None;
        let declared = match (as_type_name, data_type) {
            (Some(type_name), _) => match sequence_data_type(type_name)? {
                Ok(data_type) => Some(data_type),
                Err(ty) => {
                    other_schema_type = Some(ty);
                    None
                }
            },
            (None, declared) => declared,
        };
        let data_type = declared.unwrap_or_default();
        if declared.is_some() {
            let (type_min, type_max) = data_type.range();
            for (option, value) in [("MINVALUE", min_value), ("MAXVALUE", max_value)] {
                if let Some(value) = value.filter(|v| !(type_min..=type_max).contains(v)) {
                    return Err(ParseError::sqlstate(
                        ERRCODE_INVALID_PARAMETER_VALUE,
                        format!(
                            "{option} ({value}) is out of range for sequence data type {}",
                            data_type.name()
                        ),
                    ));
                }
            }
            if increment.unwrap_or(1) > 0 {
                max_value.get_or_insert(type_max);
            } else {
                min_value.get_or_insert(type_min);
            }
        }

        match cache {
            None | Some(Some(1)) => {}
            Some(Some(cache)) if cache < 1 => {
                return Err(ParseError::sqlstate(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!("CACHE ({cache}) must be greater than zero"),
                ));
            }
            Some(Some(cache)) => {
                return Err(ParseError::not_supported(format!(
                    "CACHE {cache} (Turso sequences do not cache values, so CACHE must be 1)"
                )));
            }
            Some(None) => {
                return Err(ParseError::not_supported(
                    "this CACHE value in CREATE SEQUENCE",
                ));
            }
        }

        Ok(Self {
            data_type,
            other_schema_type,
            start,
            increment,
            min_value,
            max_value,
            cycle,
        })
    }
}

/// The integer type that `AS type` of a sequence names, or the type of another schema that it
/// names.
fn sequence_data_type(
    type_name: &pg_query::protobuf::TypeName,
) -> Result<Result<SequenceDataType, ast::Type>, ParseError> {
    let names = extract_key_columns(&type_name.names)?;
    let name = match names.as_slice() {
        [name] => name,
        [schema, name] if is_pg_catalog(schema) => name,
        [schema, name] => {
            return Ok(Err(ast::Type {
                namespace: Some(schema.clone()),
                name: name.clone(),
                size: None,
                array_dimensions: 0,
            }))
        }
        [_, _, _] => return Err(ParseError::not_supported("a cross-database reference")),
        _ => {
            return Err(ParseError::sqlstate(
                ERRCODE_SYNTAX_ERROR,
                format!(
                    "improper qualified name (too many dotted names): {}",
                    names.join(".")
                ),
            ))
        }
    };
    // FIXME(pg-catalog): chooses the type by name. PostgreSQL looks it up in pg_type first, so
    // an unknown name fails with 42704, not 22023. A pg_type lookup and an oid check replace this.
    let integer_type = SequenceDataType::of_name(name).ok_or_else(|| {
        ParseError::sqlstate(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "sequence type must be smallint, integer, or bigint".to_string(),
        )
    })?;
    // int2, int4 and int8 take no modifier. The grammar gives a sequence type no array bounds.
    if !type_name.typmods.is_empty() {
        return Err(ParseError::syntax_error(format!(
            "type modifier is not allowed for type \"{name}\""
        )));
    }
    Ok(Ok(integer_type))
}

/// The sequence name an identity column's `SEQUENCE NAME` option gives, if
/// any, and the identity options without it. The name has to be in the
/// table's schema.
/// The name that `SEQUENCE NAME` of an identity column gives its sequence.
struct SequenceName {
    /// Only for a loaded table (mangled name). Else the sequence is in the table's schema.
    schema: Option<String>,
    name: String,
}

fn identity_sequence_name(
    options: &[pg_query::protobuf::Node],
    tbl_name: &ast::QualifiedName,
) -> Result<(Option<SequenceName>, Vec<pg_query::protobuf::Node>), ParseError> {
    use pg_query::protobuf::node::Node;

    let mut sequence_name = None;
    let mut rest = Vec::new();
    for option in options {
        let Some(Node::DefElem(elem)) = &option.node else {
            rest.push(option.clone());
            continue;
        };
        if elem.defname != "sequence_name" {
            rest.push(option.clone());
            continue;
        }
        let Some(Node::List(list)) = elem.arg.as_ref().and_then(|arg| arg.node.as_ref()) else {
            return Err(ParseError::internal_error(
                "SEQUENCE NAME: missing name".to_string(),
            ));
        };
        let parts: Vec<&str> = list
            .items
            .iter()
            .filter_map(|item| match &item.node {
                Some(Node::String(part)) => Some(part.sval.as_str()),
                _ => None,
            })
            .collect();
        let is_loaded = bare_table_name(tbl_name.name.as_str()) != tbl_name.name.as_str();
        let name = match parts.as_slice() {
            [name] => SequenceName {
                schema: None,
                name: name.to_string(),
            },
            // Stored text names the schema of a loaded table's sequence.
            [schema, name] if is_loaded => SequenceName {
                schema: Some(schema.to_string()),
                name: name.to_string(),
            },
            [schema, name] if *schema == serial_sequence_namespace(tbl_name) => SequenceName {
                schema: None,
                name: name.to_string(),
            },
            _ => {
                return Err(ParseError::not_supported(
                    "SEQUENCE NAME in a schema other than the table's",
                ))
            }
        };
        if sequence_name.replace(name).is_some() {
            return Err(ParseError::conflicting_options());
        }
    }
    Ok((sequence_name, rest))
}

/// `<table>_<column>_seq`, the name PostgreSQL gives the sequence of a serial
/// or identity column when nothing else has it.
fn default_serial_sequence_name(tbl_name: &ast::QualifiedName, column: &str) -> String {
    make_object_name(tbl_name.name.as_str(), Some(column), "seq")
}

/// The namespace of the sequences of the serial columns of table `tbl_name`:
/// the namespace of the table, or public when the table has none.
fn serial_sequence_namespace(tbl_name: &ast::QualifiedName) -> String {
    tbl_name
        .namespace
        .as_ref()
        .map(|namespace| namespace.as_str().to_string())
        .unwrap_or_else(|| "public".to_string())
}

/// The name of a table as the user knows it, for naming its constraints.
/// Core stores a table of a schema under `__turso_ns<id>_<name>` and the
/// stored text of a CREATE TABLE names it so; a constraint is named after
/// the bare name, as PostgreSQL names it. See docs/internals/namespaces.md.
pub(crate) fn bare_table_name(name: &str) -> &str {
    let Some(rest) = strip_mangled_prefix(name) else {
        return name;
    };
    let digits = rest
        .bytes()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    match rest[digits..].strip_prefix('_') {
        Some(bare) if digits > 0 => bare,
        _ => name,
    }
}

pub fn is_catalog_table_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "pg_class"
            | "pg_namespace"
            | "pg_attribute"
            | "pg_roles"
            | "pg_auth_members"
            | "pg_proc"
            | "pg_database"
            | "pg_am"
            | "pg_type"
            | "pg_collation"
            | "pg_attrdef"
            | "pg_description"
            | "pg_enum"
            | "pg_seclabels"
            | "pg_publication"
            | "pg_publication_namespace"
            | "pg_publication_rel"
            | "pg_sequence"
            | "pg_sequences"
            | "pg_constraint"
            | "pg_index"
            | "pg_inherits"
            | "pg_rewrite"
            | "pg_foreign_table"
            | "pg_partitioned_table"
            | "pg_trigger"
            | "pg_policy"
            | "pg_settings"
            | "pg_extension"
            | "pg_depend"
            | "pg_tablespace"
            | "pg_init_privs"
            | "pg_parameter_acl"
            | "pg_statistic_ext"
            | "pg_cast"
            | "pg_transform"
            | "pg_language"
            | "pg_operator"
            | "pg_opclass"
            | "pg_opfamily"
            | "pg_ts_parser"
            | "pg_ts_template"
            | "pg_ts_dict"
            | "pg_ts_config"
            | "pg_foreign_data_wrapper"
            | "pg_foreign_server"
            | "pg_user_mapping"
            | "pg_default_acl"
            | "pg_conversion"
            | "pg_range"
            | "pg_event_trigger"
            | "pg_subscription"
            | "pg_largeobject_metadata"
            | "pg_amop"
            | "pg_amproc"
            | "pg_tables"
            | "pg_indexes"
            | "pg_policies"
    )
}

/// Whether `name` is a view of information_schema that tursopg has.
///
/// FIXME(pg-catalog): This hand-codes the information_schema views that
/// tursopg implements. A lookup of the name in pg_class, in the
/// information_schema namespace, would replace it.
pub fn is_information_schema_view(name: &str) -> bool {
    matches!(
        name,
        "schemata" | "tables" | "columns" | "column_privileges"
    )
}

/// Whether `name` is a table or view of pg_catalog. `name` is compared as
/// PostgreSQL compares names, with its case, so the quoted name "PG_CLASS"
/// is not pg_class.
///
/// FIXME(pg-catalog): This hand-codes which names are relations of
/// pg_catalog, from the names that a FROM clause reads from the main
/// database. A lookup of the name in pg_class, in the pg_catalog
/// namespace, would replace it.
pub fn is_catalog_relation_name(name: &str) -> bool {
    // Every catalog name is in lowercase.
    !name.bytes().any(|byte| byte.is_ascii_uppercase()) && is_catalog_table_name(name)
}

/// Whether the catalog relation `name` is a view in PostgreSQL. PostgreSQL
/// rejects DML on these views because they do not read a single table, and
/// it does so before it checks privileges.
pub fn is_catalog_view_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "pg_roles"
            | "pg_seclabels"
            | "pg_sequences"
            | "pg_settings"
            | "pg_tables"
            | "pg_indexes"
            | "pg_policies"
    )
}

/// PostgreSQL derives a name for result columns without an explicit alias
/// (FigureColname in the server): function calls are named after the function
/// and SQL value functions after their keyword. Clients read columns by these
/// names, e.g. knex reads rows[0].version from `select version()`.
/// Casts, CASE, COLLATE and subscripts pass through the name of the
/// expression they wrap, and a field selection is named after the field. Only
/// when the wrapped expression has no name is a cast named after its outermost
/// target type and a CASE `case`, so `1::int::text` is named `text`.
fn derived_column_name(node: &pg_query::protobuf::Node) -> Option<ColumnName> {
    expression_name(node).or_else(|| cast_or_case_name(node).map(ColumnName::Known))
}

/// The name that PostgreSQL derives for a result column without an alias.
enum ColumnName {
    Known(String),
    /// The name of the first column of a scalar subquery whose leftmost
    /// SELECT has a `*` or `t.*` target. PostgreSQL expands the star before
    /// it names the subquery. The translator does not know the columns of
    /// the star, so the binding of the query gives the name
    /// (`Dialect::result_column_name_from_subquery`).
    OfStarSubquery,
}

fn expression_name(node: &pg_query::protobuf::Node) -> Option<ColumnName> {
    use pg_query::protobuf::node::Node;
    let name = match &node.node {
        Some(Node::FuncCall(func_call)) => {
            return last_string(&func_call.funcname).map(ColumnName::Known)
        }
        Some(Node::ColumnRef(col_ref)) => {
            return last_string(&col_ref.fields).map(ColumnName::Known)
        }
        Some(Node::TypeCast(type_cast)) => return expression_name(type_cast.arg.as_deref()?),
        Some(Node::CaseExpr(case_expr)) => return expression_name(case_expr.defresult.as_deref()?),
        Some(Node::CollateClause(collate)) => return expression_name(collate.arg.as_deref()?),
        Some(Node::AIndirection(indirection)) => {
            return last_string(&indirection.indirection)
                .map(ColumnName::Known)
                .or_else(|| expression_name(indirection.arg.as_deref()?))
        }
        Some(Node::SubLink(sub_link)) => return sub_link_name(sub_link),
        Some(Node::AArrayExpr(_)) => "array",
        Some(Node::CoalesceExpr(_)) => "coalesce",
        Some(Node::MinMaxExpr(min_max)) => {
            use pg_query::protobuf::MinMaxOp;
            match MinMaxOp::try_from(min_max.op) {
                Ok(MinMaxOp::IsGreatest) => "greatest",
                Ok(MinMaxOp::IsLeast) => "least",
                _ => return None,
            }
        }
        Some(Node::AExpr(a_expr))
            if a_expr.kind == pg_query::protobuf::AExprKind::AexprNullif as i32 =>
        {
            "nullif"
        }
        Some(Node::SqlvalueFunction(svf)) => {
            use pg_query::protobuf::SqlValueFunctionOp as Op;
            match Op::try_from(svf.op) {
                Ok(Op::SvfopCurrentDate) => "current_date",
                Ok(Op::SvfopCurrentTime | Op::SvfopCurrentTimeN) => "current_time",
                Ok(Op::SvfopCurrentTimestamp | Op::SvfopCurrentTimestampN) => "current_timestamp",
                Ok(Op::SvfopLocaltime | Op::SvfopLocaltimeN) => "localtime",
                Ok(Op::SvfopLocaltimestamp | Op::SvfopLocaltimestampN) => "localtimestamp",
                Ok(Op::SvfopCurrentRole) => "current_role",
                Ok(Op::SvfopCurrentUser) => "current_user",
                Ok(Op::SvfopUser) => "user",
                Ok(Op::SvfopSessionUser) => "session_user",
                Ok(Op::SvfopCurrentCatalog) => "current_catalog",
                Ok(Op::SvfopCurrentSchema) => "current_schema",
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(ColumnName::Known(name.to_string()))
}

/// The name of a subquery in an expression, as PostgreSQL's
/// FigureColnameInternal() gives it: `exists` for EXISTS, `array` for
/// ARRAY(SELECT ...), and for a scalar subquery the name of the column that
/// the subquery gives, which is `?column?` when the column has no name. When
/// a `*` gives the column, only the binding of the query knows its name. A
/// subquery that compares values, as IN does, has no name.
fn sub_link_name(sub_link: &pg_query::protobuf::SubLink) -> Option<ColumnName> {
    use pg_query::protobuf::{node::Node, SubLinkType};
    match sub_link.sub_link_type() {
        SubLinkType::ExistsSublink => Some(ColumnName::Known("exists".to_string())),
        SubLinkType::ArraySublink => Some(ColumnName::Known("array".to_string())),
        SubLinkType::ExprSublink => {
            let Some(Node::SelectStmt(select)) = &sub_link.subselect.as_deref()?.node else {
                return None;
            };
            // A set operation names its columns after its leftmost SELECT.
            let mut leftmost: &pg_query::protobuf::SelectStmt = select;
            while is_set_operation(leftmost) {
                leftmost = leftmost.larg.as_deref()?;
            }
            // VALUES names its columns column1, column2, and so on.
            if leftmost.target_list.is_empty() && !leftmost.values_lists.is_empty() {
                return Some(ColumnName::Known("column1".to_string()));
            }
            let Some(Node::ResTarget(target)) = &leftmost.target_list.first()?.node else {
                return None;
            };
            if !target.name.is_empty() {
                return Some(ColumnName::Known(target.name.clone()));
            }
            let value = target.val.as_deref()?;
            let is_star = match &value.node {
                Some(Node::AStar(_)) => true,
                Some(Node::ColumnRef(col_ref)) => col_ref
                    .fields
                    .last()
                    .is_some_and(|f| matches!(f.node, Some(Node::AStar(_)))),
                _ => false,
            };
            if is_star {
                return Some(ColumnName::OfStarSubquery);
            }
            Some(
                derived_column_name(value)
                    .unwrap_or_else(|| ColumnName::Known("?column?".to_string())),
            )
        }
        _ => None,
    }
}

fn cast_or_case_name(node: &pg_query::protobuf::Node) -> Option<String> {
    use pg_query::protobuf::node::Node;
    match &node.node {
        Some(Node::TypeCast(type_cast)) => last_string(&type_cast.type_name.as_ref()?.names),
        Some(Node::CaseExpr(_)) => Some("case".to_string()),
        Some(Node::CollateClause(collate)) => cast_or_case_name(collate.arg.as_deref()?),
        Some(Node::AIndirection(indirection)) => cast_or_case_name(indirection.arg.as_deref()?),
        _ => None,
    }
}

fn reject_duplicate_columns<'a>(
    names: impl IntoIterator<Item = &'a str>,
    what: &str,
    sqlstate: crate::SqlState,
) -> Result<(), ParseError> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if !seen.insert(name.to_string()) {
            return Err(ParseError::sqlstate(
                sqlstate,
                format!("column \"{name}\" specified more than once in {what}"),
            ));
        }
    }
    Ok(())
}

fn is_bare_star(node: &pg_query::protobuf::Node) -> bool {
    use pg_query::protobuf::node::Node;
    let Some(Node::ResTarget(res_target)) = &node.node else {
        return false;
    };
    match res_target.val.as_ref().and_then(|v| v.node.as_ref()) {
        Some(Node::AStar(_)) => true,
        Some(Node::ColumnRef(col_ref)) => {
            matches!(col_ref.fields.as_slice(), [f] if matches!(f.node, Some(Node::AStar(_))))
        }
        _ => false,
    }
}

/// Whether `node` is a `qualifier.*` RETURNING target whose qualifier, read
/// from the table name outwards, is a non-empty prefix of `target_qualifiers`.
fn is_star_qualified_by(node: &pg_query::protobuf::Node, target_qualifiers: &[&str]) -> bool {
    use pg_query::protobuf::node::Node;
    let Some(Node::ResTarget(res_target)) = &node.node else {
        return false;
    };
    let Some(Node::ColumnRef(col_ref)) = res_target.val.as_ref().and_then(|v| v.node.as_ref())
    else {
        return false;
    };
    let Some((last, qualifier)) = col_ref.fields.split_last() else {
        return false;
    };
    if !matches!(last.node, Some(Node::AStar(_)))
        || qualifier.is_empty()
        || qualifier.len() > target_qualifiers.len()
    {
        return false;
    }
    qualifier.iter().rev().zip(target_qualifiers).all(
        |(field, expected)| matches!(&field.node, Some(Node::String(s)) if s.sval == *expected),
    )
}

/// The error for `qualifier.*` in RETURNING that does not name the target.
/// When `from_clause`, the FROM clause of an UPDATE, is not empty, it is
/// 0A000, because core returns only the target row and the star can name an
/// entry of FROM. Otherwise it is the error of PostgreSQL. None when the node
/// is not such a star, or when only the schema that the target resolves to
/// decides it, which the translator does not know.
fn star_qualified_by_other_table(
    node: &pg_query::protobuf::Node,
    target: &pg_query::protobuf::RangeVar,
    from_clause: &[pg_query::protobuf::Node],
) -> Option<ParseError> {
    use pg_query::protobuf::node::Node;
    let Some(Node::ResTarget(res_target)) = &node.node else {
        return None;
    };
    let Some(Node::ColumnRef(col_ref)) = res_target.val.as_ref().and_then(|v| v.node.as_ref())
    else {
        return None;
    };
    let (last, qualifier) = col_ref.fields.split_last()?;
    if !matches!(last.node, Some(Node::AStar(_))) {
        return None;
    }
    if !from_clause.is_empty() {
        // FIXME(pg-update-from-returning): core keeps only the target row for RETURNING,
        // not the joined FROM rows.
        return Some(ParseError::not_supported(
            "RETURNING a column of a table of FROM in UPDATE",
        ));
    }
    let names = qualifier
        .iter()
        .map(|field| match &field.node {
            Some(Node::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let (table, schema_qualified) = match names.as_slice() {
        [table] => (*table, false),
        [_, table] => (*table, true),
        _ => return None,
    };
    if table != target.relname {
        return Some(ParseError::sqlstate(
            ERRCODE_UNDEFINED_TABLE,
            format!("missing FROM-clause entry for table \"{table}\""),
        ));
    }
    let aliased = target
        .alias
        .as_ref()
        .is_some_and(|alias| !alias.aliasname.is_empty());
    if schema_qualified && !aliased && target.schemaname.is_empty() {
        return None;
    }
    Some(ParseError::sqlstate(
        ERRCODE_UNDEFINED_TABLE,
        format!("invalid reference to FROM-clause entry for table \"{table}\""),
    ))
}

/// The error of PostgreSQL for a LATERAL item in the FROM clause of an UPDATE
/// that reads a column of the target table. The target is in scope in such an
/// item, also in its subqueries, but PostgreSQL does not let the item read it.
/// A function item counts as LATERAL, as in PostgreSQL. A FROM item that is
/// not LATERAL cannot see the target at all, also not in a LATERAL item inside
/// it, and the engine reports that. None when no LATERAL item names the target
/// as the table of a column, or when some FROM item has the name of the target
/// too, because then the name can be a reference to that item.
fn lateral_reference_to_update_target(
    from_clause: &[pg_query::protobuf::Node],
    target: &pg_query::protobuf::RangeVar,
) -> Option<ParseError> {
    let refname = target
        .alias
        .as_ref()
        .map(|alias| alias.aliasname.as_str())
        .filter(|alias| !alias.is_empty())
        .unwrap_or(&target.relname);
    let target_names = [refname, target.relname.as_str()];
    let from_nodes = from_clause
        .iter()
        .filter_map(|item| item.node.as_ref())
        .flat_map(|item| item.nodes())
        .map(|(node, ..)| node)
        .collect::<Vec<_>>();
    if from_nodes
        .iter()
        .flat_map(range_names)
        .any(|name| target_names.contains(&name))
    {
        return None;
    }
    let mut lateral_items = Vec::new();
    for item in from_clause {
        collect_lateral_items(item, &mut lateral_items);
    }
    let reads_target = lateral_items
        .into_iter()
        .filter_map(|item| item.node.as_ref())
        .flat_map(|item| item.nodes())
        .filter_map(|(node, ..)| column_qualifier(&node))
        .any(|qualifier| target_names.contains(&qualifier));
    reads_target.then(|| {
        ParseError::sqlstate(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("invalid reference to FROM-clause entry for table \"{refname}\""),
        )
    })
}

/// The LATERAL items and the function items of FROM item `item`: the item
/// itself, or the items that its joins combine. Not the items inside a
/// subquery, which have their own FROM clause.
fn collect_lateral_items<'a>(
    item: &'a pg_query::protobuf::Node,
    out: &mut Vec<&'a pg_query::protobuf::Node>,
) {
    use pg_query::protobuf::node::Node;
    match &item.node {
        Some(Node::RangeSubselect(subselect)) if subselect.lateral => out.push(item),
        Some(Node::RangeFunction(_)) => out.push(item),
        Some(Node::JoinExpr(join)) => {
            for side in [&join.larg, &join.rarg].into_iter().flatten() {
                collect_lateral_items(side, out);
            }
        }
        _ => {}
    }
}

/// Refuses a recursive CTE term that PostgreSQL accepts but core runs differently.
fn check_engine_runs_recursive_term(
    cte: &pg_query::protobuf::CommonTableExpr,
) -> Result<(), ParseError> {
    use pg_query::protobuf::node::Node;
    let union_and_term = match cte.ctequery.as_ref().and_then(|query| query.node.as_ref()) {
        Some(Node::SelectStmt(union)) => union.rarg.as_deref().map(|term| (union, term)),
        _ => None,
    };
    let Some((union, recursive_term)) = union_and_term else {
        return Err(ParseError::internal_error(
            "a recursive query has no recursive term",
        ));
    };
    // FIXME(pg-recursive-union): core runs the term once per row, not per iteration over a
    // working table. A working table that the term scans replaces this.
    //
    // DISTINCT once per row misses the duplicates between rows. UNION removes them, so
    // `SELECT 1 UNION SELECT DISTINCT n + 1 FROM r` works. UNION ALL keeps them. DISTINCT ON,
    // which has key nodes, picks one row of the iteration.
    let distinct = &recursive_term.distinct_clause;
    let refuses_distinct =
        !distinct.is_empty() && (union.all || distinct.iter().any(|key| key.node.is_some()));
    let refused = if is_set_operation(recursive_term) {
        Some("a recursive term that is a set operation")
    } else if has_own_select_clauses(recursive_term) {
        Some("ORDER BY, LIMIT, OFFSET or WITH in the recursive term of a recursive query")
    } else if refuses_distinct {
        Some("DISTINCT in the recursive term of a recursive query")
    } else if !recursive_term
        .from_clause
        .iter()
        .any(|item| names_table_in_from(item, &cte.ctename))
    {
        Some("a recursive reference in a subquery of the recursive term")
    } else {
        None
    };
    match refused {
        Some(what) => Err(ParseError::not_supported(what)),
        None => Ok(()),
    }
}

/// Whether a FROM item is the unqualified table `name`, or a join that contains it.
fn names_table_in_from(item: &pg_query::protobuf::Node, name: &str) -> bool {
    use pg_query::protobuf::node::Node;
    match &item.node {
        Some(Node::RangeVar(table)) => table.schemaname.is_empty() && table.relname == name,
        Some(Node::JoinExpr(join)) => [&join.larg, &join.rarg]
            .into_iter()
            .flatten()
            .any(|side| names_table_in_from(side, name)),
        _ => false,
    }
}

/// The names that a FROM item, a join or a CTE gives to its rows. For a
/// table, the name of the table too, also when the table has an alias.
fn range_names<'a>(node: &pg_query::NodeRef<'a>) -> Vec<&'a str> {
    use pg_query::NodeRef;
    let alias = |alias: &'a Option<pg_query::protobuf::Alias>| {
        alias.iter().map(|alias| alias.aliasname.as_str()).collect()
    };
    match node {
        NodeRef::RangeVar(table) => {
            let mut names: Vec<_> = alias(&table.alias);
            names.push(table.relname.as_str());
            names
        }
        NodeRef::RangeSubselect(item) => alias(&item.alias),
        NodeRef::RangeFunction(item) => alias(&item.alias),
        NodeRef::JoinExpr(join) => alias(&join.alias),
        NodeRef::CommonTableExpr(cte) => vec![cte.ctename.as_str()],
        _ => Vec::new(),
    }
}

/// Whether `node` has a column reference `old.x` or `new.x` that PostgreSQL 18
/// reads as the old or new row, which is when the target is not itself named
/// `old` or `new`.
fn names_old_or_new_row(node: &pg_query::protobuf::Node, target_qualifiers: &[&str]) -> bool {
    let Some(node) = node.node.as_ref() else {
        return false;
    };
    node.nodes().iter().any(|(node, ..)| {
        matches!(column_qualifier(node), Some(qualifier @ ("old" | "new"))
            if !target_qualifiers.contains(&qualifier))
    })
}

/// The table name of a column reference `table.column`.
fn column_qualifier<'a>(node: &pg_query::NodeRef<'a>) -> Option<&'a str> {
    use pg_query::protobuf::node::Node;
    let pg_query::NodeRef::ColumnRef(column_ref) = node else {
        return None;
    };
    let [qualifier, _] = column_ref.fields.as_slice() else {
        return None;
    };
    match &qualifier.node {
        Some(Node::String(name)) => Some(name.sval.as_str()),
        _ => None,
    }
}

fn last_string(names: &[pg_query::protobuf::Node]) -> Option<String> {
    names
        .iter()
        .filter_map(|n| match &n.node {
            Some(pg_query::protobuf::node::Node::String(s)) => Some(s.sval.clone()),
            _ => None,
        })
        .next_back()
}

/// Extract a string value from a DefElem's arg.
fn def_elem_string_val(def: &pg_query::protobuf::DefElem) -> Option<String> {
    let arg = def.arg.as_deref()?;
    match &arg.node {
        Some(pg_query::protobuf::node::Node::String(s)) => Some(s.sval.clone()),
        _ => None,
    }
}

/// Internal DDL plan for FK constraints — used during CREATE TABLE translation.
struct PgForeignKey {
    name: Option<String>,
    ref_table: String,
    ref_columns: Vec<String>,
    on_delete: Option<String>,
    on_update: Option<String>,
}

/// The name of the superuser that PostgreSQL creates with every database
/// cluster. In turso it is the built-in superuser role, which every
/// connection starts as.
pub const BOOTSTRAP_SUPERUSER_NAME: &str = "postgres";

fn translate_create_role(
    stmt: &pg_query::protobuf::CreateRoleStmt,
) -> Result<ast::Stmt, ParseError> {
    use pg_query::protobuf::RoleStmtType;

    match RoleStmtType::try_from(stmt.stmt_type) {
        Ok(RoleStmtType::RolestmtRole) => {}
        Ok(RoleStmtType::RolestmtUser) => return Err(ParseError::not_supported("CREATE USER")),
        Ok(RoleStmtType::RolestmtGroup) => {
            return Err(
                ParseError::not_supported("CREATE GROUP").with_hint("Use CREATE ROLE instead.")
            )
        }
        _ => {
            return Err(ParseError::internal_error(format!(
                "unknown CREATE ROLE statement type: {}",
                stmt.stmt_type
            )))
        }
    }
    let mut options = ast::RoleOptions::default();
    let mut seen = std::collections::HashSet::new();
    for option in &stmt.options {
        let Some(pg_query::protobuf::node::Node::DefElem(elem)) = option.node.as_ref() else {
            return Err(ParseError::internal_error(
                "CREATE ROLE: invalid role option".to_string(),
            ));
        };
        if !seen.insert(elem.defname.as_str()) {
            return Err(ParseError::conflicting_options());
        }
        match elem.defname.as_str() {
            "inherit" => options.inherit = extract_def_elem_bool(elem),
            "bypassrls" => options.bypassrls = extract_def_elem_bool(elem),
            // A role cannot log in unless it is the built-in superuser, so
            // NOLOGIN changes nothing.
            "canlogin" if !extract_def_elem_bool(elem) => {}
            _ => {
                return Err(ParseError::not_supported(format!(
                    "CREATE ROLE option {}",
                    role_option_keyword(elem)
                )))
            }
        }
    }
    if stmt.role.starts_with("pg_") {
        return Err(ParseError::sqlstate(
            ERRCODE_RESERVED_NAME,
            format!("role name \"{}\" is reserved", stmt.role),
        ));
    }
    if stmt.role == BOOTSTRAP_SUPERUSER_NAME {
        return Err(ParseError::sqlstate(
            ERRCODE_DUPLICATE_OBJECT,
            format!("role \"{BOOTSTRAP_SUPERUSER_NAME}\" already exists"),
        ));
    }
    Ok(ast::Stmt::CreateRole {
        role_name: stmt.role.clone(),
        options,
    })
}

/// `GRANT role TO role` or `REVOKE role FROM role`. A membership is stored
/// without options, so the options of the statement, `GRANTED BY` and
/// `CASCADE` are refused rather than ignored.
fn translate_grant_role(stmt: &pg_query::protobuf::GrantRoleStmt) -> Result<ast::Stmt, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::DropBehavior;

    let statement = if stmt.is_grant { "GRANT" } else { "REVOKE" };
    // GRANT gives options as `WITH ADMIN OPTION`, `WITH INHERIT TRUE` or
    // `WITH SET FALSE`. REVOKE takes one away as `ADMIN OPTION FOR`.
    if let Some(option) = stmt.opt.first() {
        let Some(Node::DefElem(elem)) = &option.node else {
            return Err(ParseError::internal_error(format!(
                "{statement}: unexpected role membership option"
            )));
        };
        let option = elem.defname.to_uppercase();
        return Err(ParseError::not_supported(
            match (stmt.is_grant, option.as_str()) {
                (true, "ADMIN") => "GRANT ... WITH ADMIN OPTION".to_string(),
                (true, _) => format!("GRANT ... WITH {option}"),
                (false, _) => format!("REVOKE {option} OPTION FOR"),
            },
        ));
    }
    if stmt.grantor.is_some() {
        return Err(ParseError::not_supported(format!(
            "{statement} ... GRANTED BY"
        )));
    }
    if stmt.behavior == DropBehavior::DropCascade as i32 {
        return Err(ParseError::not_supported(
            "REVOKE of role membership with CASCADE",
        ));
    }
    let roles = stmt
        .granted_roles
        .iter()
        .map(|role| {
            let Some(Node::AccessPriv(role)) = &role.node else {
                return Err(ParseError::internal_error(format!(
                    "{statement}: unexpected role node"
                )));
            };
            // The grammar takes roles in the same list as privileges, which
            // may name columns.
            if role.priv_name.is_empty() || !role.cols.is_empty() {
                return Err(ParseError::sqlstate(
                    ERRCODE_INVALID_GRANT_OPERATION,
                    "column names cannot be included in GRANT/REVOKE ROLE".to_string(),
                ));
            }
            Ok(role.priv_name.clone())
        })
        .collect::<Result<_, _>>()?;
    Ok(ast::Stmt::Grant(ast::Grant {
        revoke: !stmt.is_grant,
        objects: ast::GrantObjects::Roles(roles),
        grantees: role_list(&stmt.grantee_roles, statement)?,
    }))
}

/// The keyword that a CREATE ROLE option is written with, such as `NOLOGIN`
/// for the option PostgreSQL's parser names `canlogin` with value false.
fn role_option_keyword(elem: &pg_query::protobuf::DefElem) -> String {
    let keyword = match elem.defname.as_str() {
        "superuser" => "SUPERUSER",
        "createrole" => "CREATEROLE",
        "isreplication" => "REPLICATION",
        "createdb" => "CREATEDB",
        "canlogin" => "LOGIN",
        "inherit" => "INHERIT",
        "bypassrls" => "BYPASSRLS",
        "password" => return "PASSWORD".to_string(),
        "connectionlimit" => return "CONNECTION LIMIT".to_string(),
        "validUntil" => return "VALID UNTIL".to_string(),
        "sysid" => return "SYSID".to_string(),
        "rolemembers" => return "ROLE".to_string(),
        "adminmembers" => return "ADMIN".to_string(),
        "addroleto" => return "IN ROLE".to_string(),
        other => return other.to_uppercase(),
    };
    if extract_def_elem_bool(elem) {
        keyword.to_string()
    } else {
        format!("NO{keyword}")
    }
}

/// PostgreSQL's error for a clause that the command of the policy does not allow (`CreatePolicy`).
pub(crate) fn refused_policy_clause(
    policy: &pg_query::protobuf::CreatePolicyStmt,
) -> Option<&'static str> {
    match policy.cmd_name.as_str() {
        "select" | "delete" if policy.with_check.is_some() => {
            Some("WITH CHECK cannot be applied to SELECT or DELETE")
        }
        "insert" if policy.qual.is_some() => Some("only WITH CHECK expression allowed for INSERT"),
        _ => None,
    }
}

/// Port of `policy_role_list_to_array`, which stops at PUBLIC. Example: `TO PUBLIC, r` works
/// when no role `r` exists, and `TO r, PUBLIC` fails.
pub(crate) fn policy_roles(
    policy: &pg_query::protobuf::CreatePolicyStmt,
) -> Result<crate::PolicyRoles, ParseError> {
    let mut roles = role_list(&policy.roles, "CREATE POLICY")?;
    let public = roles
        .iter()
        .position(|role| matches!(role, ast::Grantee::Public));
    let ignores_roles = public.is_some() && roles.len() > 1;
    if let Some(public) = public {
        roles.truncate(public + 1);
    }
    Ok(crate::PolicyRoles {
        roles,
        ignores_roles,
    })
}

/// `DROP POLICY name ON table`. A policy has no schema of its own; its name
/// list is the table's name followed by the policy's.
fn translate_drop_policy(drop: &pg_query::protobuf::DropStmt) -> Result<ast::Stmt, ParseError> {
    use pg_query::protobuf::node::Node;

    if drop.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32 {
        return Err(ParseError::not_supported("DROP POLICY ... CASCADE")
            .with_hint("Remove CASCADE; nothing depends on a policy."));
    }
    let [object] = drop.objects.as_slice() else {
        return Err(ParseError::internal_error("DROP POLICY: invalid name"));
    };
    let Some(Node::List(list)) = &object.node else {
        return Err(ParseError::internal_error("DROP POLICY: invalid name"));
    };
    let names = extract_key_columns(&list.items)?;
    let (tbl_name, policy_name) = match names.as_slice() {
        [table, policy] => (
            ast::QualifiedName::single(exact_name(table.clone())),
            policy,
        ),
        [schema, table, policy] => (
            ast::QualifiedName::fullname(
                exact_name(schema_qualifier(schema)?),
                exact_name(table.clone()),
            ),
            policy,
        ),
        _ => {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "DROP POLICY: invalid name",
            ))
        }
    };
    Ok(ast::Stmt::DropPolicy {
        if_exists: drop.missing_ok,
        policy_name: ast::Name::exact(policy_name.clone()),
        tbl_name,
    })
}

/// The roles of a role list, such as a policy's TO clause, which
/// `statement` names in its errors.
fn role_list(
    roles: &[pg_query::protobuf::Node],
    statement: &str,
) -> Result<Vec<ast::Grantee>, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::RoleSpecType;

    roles
        .iter()
        .map(|role| {
            let Some(Node::RoleSpec(spec)) = &role.node else {
                return Err(ParseError::internal_error(format!(
                    "{statement}: unexpected role node"
                )));
            };
            match RoleSpecType::try_from(spec.roletype) {
                Ok(RoleSpecType::RolespecPublic) => Ok(ast::Grantee::Public),
                Ok(RoleSpecType::RolespecCurrentRole | RoleSpecType::RolespecCurrentUser) => {
                    Ok(ast::Grantee::Role(ast::RoleSpec::CurrentRole))
                }
                Ok(RoleSpecType::RolespecSessionUser) => {
                    Ok(ast::Grantee::Role(ast::RoleSpec::SessionUser))
                }
                Ok(RoleSpecType::RolespecCstring) => Ok(ast::Grantee::Role(ast::RoleSpec::Name(
                    spec.rolename.clone(),
                ))),
                _ => Err(ParseError::internal_error(format!(
                    "{statement}: unknown role kind"
                ))),
            }
        })
        .collect()
}

/// Writes a hex (`0x`), octal (`0o`) or binary (`0b`) integer literal in
/// decimal digits. Turso's numeric literal parser reads only decimal and hex
/// text, and reads hex the SQLite way, so a value above i64 wraps around.
/// Strip digit separators before deciding whether a value fits in an integer.
fn decimal_literal(literal: &str) -> String {
    let literal = literal.replace('_', "");
    let (sign, unsigned) = match literal.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", literal.as_str()),
    };
    let radix = match unsigned.get(..2) {
        Some("0x" | "0X") => 16,
        Some("0o" | "0O") => 8,
        Some("0b" | "0B") => 2,
        _ => return literal,
    };
    // Decimal digits, least significant first. A literal can be longer than
    // any integer type, so the digits are converted one at a time.
    let mut decimal = vec![0u32];
    for c in unsigned[2..].chars() {
        let mut carry = c.to_digit(radix).expect("the parser checked each digit");
        for digit in decimal.iter_mut() {
            let value = *digit * radix + carry;
            *digit = value % 10;
            carry = value / 10;
        }
        while carry > 0 {
            decimal.push(carry % 10);
            carry /= 10;
        }
    }
    let digits: String = decimal
        .iter()
        .rev()
        .map(|d| char::from_digit(*d, 10).unwrap())
        .collect();
    format!("{sign}{digits}")
}

/// Extract an integer value from a DefElem's arg node.
fn extract_def_elem_int(elem: &pg_query::protobuf::DefElem) -> Option<i64> {
    use pg_query::protobuf::node::Node;
    match elem.arg.as_ref().and_then(|n| n.node.as_ref()) {
        Some(Node::Integer(i)) => Some(i.ival as i64),
        Some(Node::Float(f)) => decimal_literal(&f.fval).parse::<i64>().ok(),
        _ => None,
    }
}

fn extract_def_elem_bool(elem: &pg_query::protobuf::DefElem) -> bool {
    use pg_query::protobuf::node::Node;
    match elem.arg.as_ref().and_then(|n| n.node.as_ref()) {
        Some(Node::Boolean(b)) => b.boolval,
        Some(Node::Integer(i)) => i.ival != 0,
        _ => false,
    }
}

/// Check the generated columns among `table_elts`, which declares every column of the table
/// when `has_all_columns` is set, in a table that already has `existing_generated_columns`.
fn validate_generated_columns<'a>(
    table_elts: &'a [pg_query::protobuf::Node],
    relation: &'a pg_query::protobuf::RangeVar,
    has_all_columns: bool,
    existing_generated_columns: &'a [String],
) -> Result<(), ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::ConstrType;

    let constraints_of = |col: &'_ pg_query::protobuf::ColumnDef| {
        col.constraints
            .iter()
            .filter_map(|c| match &c.node {
                Some(Node::Constraint(c)) => Some(c.as_ref().clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let is_generated = |c: &pg_query::protobuf::Constraint| {
        ConstrType::try_from(c.contype) == Ok(ConstrType::ConstrGenerated)
    };
    let table_name = bare_table_name(&relation.relname);
    let mut table = GenerationTable {
        schema_name: if table_name != relation.relname || relation.schemaname.is_empty() {
            None
        } else {
            Some(relation.schemaname.as_str())
        },
        table_name,
        columns: Vec::new(),
        has_all_columns,
        generated_columns: existing_generated_columns
            .iter()
            .map(String::as_str)
            .collect(),
    };
    let mut table_foreign_keys = Vec::new();
    for elt in table_elts {
        match &elt.node {
            Some(Node::ColumnDef(col)) => {
                table.columns.push(col.colname.as_str());
                if constraints_of(col).iter().any(is_generated) {
                    table.generated_columns.push(col.colname.as_str());
                }
            }
            Some(Node::Constraint(c)) => {
                if ConstrType::try_from(c.contype) == Ok(ConstrType::ConstrForeign) {
                    table_foreign_keys.push(c.as_ref().clone());
                }
            }
            _ => table.has_all_columns = false,
        }
    }
    for elt in table_elts {
        let Some(Node::ColumnDef(col)) = &elt.node else {
            continue;
        };
        let constraints = constraints_of(col);
        let mut generation_clauses = constraints.iter().filter(|c| is_generated(c));
        let Some(generated) = generation_clauses.next() else {
            continue;
        };
        if generation_clauses.next().is_some() {
            return Err(ParseError::sqlstate(
                ERRCODE_SYNTAX_ERROR,
                format!(
                    "multiple generation clauses specified for column \"{}\" of table \"{}\"",
                    col.colname, table.table_name
                ),
            ));
        }
        if let Some(expr) = &generated.raw_expr {
            validate_generation_expression(expr, &table)?;
        }
        for constraint in &constraints {
            if ConstrType::try_from(constraint.contype) == Ok(ConstrType::ConstrForeign) {
                reject_foreign_key_actions_on_generated_column(constraint)?;
            }
        }
    }
    for fk in &table_foreign_keys {
        let columns = extract_key_columns(&fk.fk_attrs)?;
        if columns
            .iter()
            .any(|c| table.generated_columns.contains(&c.as_str()))
        {
            reject_foreign_key_actions_on_generated_column(fk)?;
        }
    }
    Ok(())
}

/// The table whose generation expressions are being checked.
struct GenerationTable<'a> {
    /// `None` when the schema is not known from the statement.
    schema_name: Option<&'a str>,
    table_name: &'a str,
    columns: Vec<&'a str>,
    has_all_columns: bool,
    generated_columns: Vec<&'a str>,
}

/// Refuses a subquery, a parameter, a window function or a non-plain column in a generation
/// expression. The typer checks the rest against pg_proc.
fn validate_generation_expression(
    expr: &pg_query::protobuf::Node,
    table: &GenerationTable<'_>,
) -> Result<(), ParseError> {
    let error =
        |sqlstate: crate::SqlState, message: String| ParseError::sqlstate(sqlstate, message);
    let Some(root) = expr.node.as_ref() else {
        return Ok(());
    };
    for (node, ..) in root.nodes() {
        if let NodeRef::ColumnRef(column) = node {
            validate_column_reference(column, table)?;
        }
    }
    for (node, ..) in root.nodes() {
        match node {
            NodeRef::SubLink(_) => {
                return Err(error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "cannot use subquery in column generation expression".to_string(),
                ));
            }
            NodeRef::ParamRef(param) => {
                return Err(error(
                    ERRCODE_UNDEFINED_PARAMETER,
                    format!("there is no parameter ${}", param.number),
                ));
            }
            NodeRef::FuncCall(call) if call.over.is_some() => {
                return Err(error(
                    ERRCODE_WINDOWING_ERROR,
                    "window functions are not allowed in column generation expressions".to_string(),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn validate_column_reference(
    column: &pg_query::protobuf::ColumnRef,
    table: &GenerationTable<'_>,
) -> Result<(), ParseError> {
    let error =
        |sqlstate: crate::SqlState, message: String| ParseError::sqlstate(sqlstate, message);
    let names: Vec<&str> = column
        .fields
        .iter()
        .filter_map(|f| match &f.node {
            Some(pg_query::protobuf::node::Node::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect();
    let Some((&name, qualifiers)) = names.split_last() else {
        return Ok(());
    };
    validate_column_qualifiers(qualifiers, table)?;
    if is_system_column(name) {
        return Err(error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("cannot use system column \"{name}\" in column generation expression"),
        ));
    }
    if table.has_all_columns && !table.columns.contains(&name) {
        return Err(error(
            ERRCODE_UNDEFINED_COLUMN,
            format!("column \"{name}\" does not exist"),
        ));
    }
    if table.generated_columns.contains(&name) {
        return Err(error(
            ERRCODE_INVALID_OBJECT_DEFINITION,
            format!("cannot use generated column \"{name}\" in column generation expression"),
        ));
    }
    Ok(())
}

/// Check the `table` or `schema.table` that qualifies a column of a generation expression.
fn validate_column_qualifiers(
    qualifiers: &[&str],
    table: &GenerationTable<'_>,
) -> Result<(), ParseError> {
    let (schema, qualifying_table) = match qualifiers {
        [] => return Ok(()),
        [qualifying_table] => (None, *qualifying_table),
        [schema, qualifying_table] => (Some(*schema), *qualifying_table),
        _ => return Err(ParseError::not_supported("a cross-database reference")),
    };
    if qualifying_table != table.table_name {
        return Err(ParseError::sqlstate(
            ERRCODE_UNDEFINED_TABLE,
            format!("missing FROM-clause entry for table \"{qualifying_table}\""),
        ));
    }
    if let (Some(schema), Some(table_schema)) = (schema, table.schema_name) {
        if schema != table_schema {
            return Err(ParseError::sqlstate(
                ERRCODE_UNDEFINED_TABLE,
                format!("invalid reference to FROM-clause entry for table \"{qualifying_table}\""),
            ));
        }
    }
    Ok(())
}

/// The constraint names of a CREATE TABLE, for the names of unnamed constraints.
#[derive(Default)]
struct ConstraintNames {
    /// The names that the statement gives to the constraints that are not
    /// NOT NULL, and the names chosen so far.
    used: std::collections::HashSet<String>,
    /// The names of the CHECK constraints so far.
    checks: std::collections::HashSet<String>,
    /// The names that the statement gives to NOT NULL constraints.
    not_null: std::collections::HashSet<String>,
    /// The name of each PRIMARY KEY and UNIQUE constraint, by the location of
    /// the constraint in the statement.
    keys: std::collections::HashMap<i32, String>,
}

impl ConstraintNames {
    /// The name of the PRIMARY KEY or UNIQUE constraint `constraint`.
    fn key_name(&self, constraint: &pg_query::protobuf::Constraint) -> ast::Name {
        let name = self
            .keys
            .get(&constraint.location)
            .expect("each PRIMARY KEY and UNIQUE constraint of a new table has a name");
        exact_name(name.clone())
    }
}

/// The pseudo-column that returns the row id of a table. It is a Turso extension, so the name is
/// reserved: no column can have it, and it is read-only.
pub const ROW_ID_NAME: &str = "__turso_rowid";

/// Rejects `name` when it is [ROW_ID_NAME]. `name` is a column to create or to write.
fn reject_row_id_name(name: &str) -> Result<(), ParseError> {
    match name == ROW_ID_NAME {
        true => Err(ParseError::not_supported(format!(
            "{ROW_ID_NAME} as a column to create or to write"
        ))),
        false => Ok(()),
    }
}

/// Refuses `name`, the name of a new column, when it is a system column name.
fn reject_system_column_name(name: &str) -> Result<(), ParseError> {
    reject_row_id_name(name)?;
    match is_system_column(name) {
        true => Err(ParseError::sqlstate(
            ERRCODE_DUPLICATE_COLUMN,
            format!("column name \"{name}\" conflicts with a system column name"),
        )),
        false => Ok(()),
    }
}

/// Whether `name` is a PostgreSQL system column.
pub fn is_system_column(name: &str) -> bool {
    matches!(
        name,
        "tableoid" | "ctid" | "xmin" | "xmax" | "cmin" | "cmax"
    )
}

/// Reject the foreign key actions that would write to a generated column.
fn reject_foreign_key_actions_on_generated_column(
    constraint: &pg_query::protobuf::Constraint,
) -> Result<(), ParseError> {
    let error = |event: &str| {
        ParseError::sqlstate(
            ERRCODE_SYNTAX_ERROR,
            format!(
                "invalid {event} action for foreign key constraint containing generated column"
            ),
        )
    };
    if matches!(constraint.fk_upd_action.as_str(), "c" | "n" | "d") {
        return Err(error("ON UPDATE"));
    }
    if matches!(constraint.fk_del_action.as_str(), "n" | "d") {
        return Err(error("ON DELETE"));
    }
    Ok(())
}

/// Refuses a CREATE TABLE that writes a `FOREIGN KEY` table constraint with
/// CASCADE, SET NULL or SET DEFAULT before a column whose `REFERENCES` clause
/// names the same table with RESTRICT for the same event.
///
/// FIXME(pg-triggers): PostgreSQL applies the keys of a parent row in the
/// order of their creation, and RESTRICT looks for child rows only at its
/// turn. PostgreSQL 17.12 deletes the child row of
/// `CREATE TABLE c(FOREIGN KEY (a) REFERENCES p ON DELETE CASCADE,
/// a int REFERENCES p ON DELETE RESTRICT)` when the parent row is deleted.
/// PostgresDialect checks RESTRICT before all actions, so in Turso the DELETE
/// fails. The order of the keys in the text does not change this. A queue of
/// trigger events for each statement would replace this.
fn reject_restrict_reference_after_table_foreign_key_action(
    table_elts: &[pg_query::protobuf::Node],
) -> Result<(), ParseError> {
    use pg_query::protobuf::node::Node;

    let mut table_constraints: Vec<TableForeignKeyRef<'_>> = Vec::new();
    for elt in table_elts {
        match &elt.node {
            Some(Node::Constraint(_)) => {
                if let Some(fk) = extract_table_fk_ref(elt)? {
                    table_constraints.push(fk);
                }
            }
            Some(Node::ColumnDef(col)) => {
                for constraint in &col.constraints {
                    let Some(col_fk) = extract_table_fk_ref(constraint)? else {
                        continue;
                    };
                    if !table_constraints
                        .iter()
                        .any(|table_fk| table_fk.acts_before_restrict_of(&col_fk))
                    {
                        continue;
                    }

                    let table_name = bare_table_name(col_fk.parent_table);
                    let parent = if col_fk.parent_schema.is_empty() {
                        table_name.to_string()
                    } else {
                        format!("{}.{table_name}", col_fk.parent_schema)
                    };
                    return Err(ParseError::not_supported(format!(
                        "a REFERENCES clause with RESTRICT of column \"{}\" to table \"{parent}\" after a FOREIGN KEY constraint to the same table with an action",
                        col.colname
                    )));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The parent table and the actions of a foreign key of a CREATE TABLE.
struct TableForeignKeyRef<'a> {
    parent_schema: &'a str,
    parent_table: &'a str,
    on_delete: PgFkAction,
    on_update: PgFkAction,
}

impl TableForeignKeyRef<'_> {
    /// Whether `self` changes child rows on an event for which `later`, a key
    /// to the same table, has RESTRICT.
    fn acts_before_restrict_of(&self, later: &TableForeignKeyRef<'_>) -> bool {
        let acts_before_restrict = |first: PgFkAction, second: PgFkAction| {
            first.changes_child_rows() && matches!(second, PgFkAction::Restrict)
        };
        self.parent_schema == later.parent_schema
            && self.parent_table == later.parent_table
            && (acts_before_restrict(self.on_delete, later.on_delete)
                || acts_before_restrict(self.on_update, later.on_update))
    }
}

fn extract_table_fk_ref(
    node: &pg_query::protobuf::Node,
) -> Result<Option<TableForeignKeyRef<'_>>, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::ConstrType;

    let Some(Node::Constraint(c)) = &node.node else {
        return Ok(None);
    };
    if c.contype != ConstrType::ConstrForeign as i32 {
        return Ok(None);
    }
    let Some(pktable) = &c.pktable else {
        return Ok(None);
    };
    Ok(Some(TableForeignKeyRef {
        parent_schema: pktable.schemaname.as_str(),
        parent_table: pktable.relname.as_str(),
        on_delete: PgFkAction::parse(&c.fk_del_action)?,
        on_update: PgFkAction::parse(&c.fk_upd_action)?,
    }))
}

/// Extract a foreign key constraint from a PG Constraint node.
fn extract_foreign_key(
    constraint: &pg_query::protobuf::Constraint,
) -> Result<PgForeignKey, ParseError> {
    let pktable = constraint
        .pktable
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("REFERENCES missing table name"))?;
    if !pktable.schemaname.is_empty() && schema_qualifier(&pktable.schemaname)? != "main" {
        return Err(ParseError::not_supported(
            "a foreign key naming a table of a schema that was not replaced by its mangled name",
        ));
    }
    let ref_table = pktable.relname.clone();
    let ref_columns = extract_key_columns(&constraint.pk_attrs)?;
    let on_delete = PgFkAction::parse(&constraint.fk_del_action)?.to_sql();
    let on_update = PgFkAction::parse(&constraint.fk_upd_action)?.to_sql();

    Ok(PgForeignKey {
        name: (!constraint.conname.is_empty()).then(|| constraint.conname.clone()),
        ref_table,
        ref_columns,
        on_delete,
        on_update,
    })
}

/// Referential action of a PostgreSQL foreign key constraint.
/// PG protobuf codes: `""` / `"a"` = NO ACTION, `"r"` = RESTRICT,
/// `"c"` = CASCADE, `"n"` = SET NULL, `"d"` = SET DEFAULT.
#[derive(Clone, Copy)]
enum PgFkAction {
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

impl PgFkAction {
    fn parse(action: &str) -> Result<Self, ParseError> {
        match action {
            "" | "a" => Ok(Self::NoAction),
            "r" => Ok(Self::Restrict),
            "c" => Ok(Self::Cascade),
            "n" => Ok(Self::SetNull),
            "d" => Ok(Self::SetDefault),
            other => Err(ParseError::internal_error(format!(
                "unknown foreign key action: {other}"
            ))),
        }
    }

    fn changes_child_rows(self) -> bool {
        match self {
            Self::Cascade | Self::SetNull | Self::SetDefault => true,
            Self::NoAction | Self::Restrict => false,
        }
    }

    fn to_sql(self) -> Option<String> {
        match self {
            Self::NoAction => None,
            Self::Restrict => Some("RESTRICT".into()),
            Self::Cascade => Some("CASCADE".into()),
            Self::SetNull => Some("SET NULL".into()),
            Self::SetDefault => Some("SET DEFAULT".into()),
        }
    }
}

/// Represents a parsed SET statement from the PostgreSQL protocol.
pub struct PgSetStmt {
    pub name: String,
    pub to: PgSetTo,
    pub is_local: bool,
}

/// What a SET statement sets its parameter to.
pub enum PgSetTo {
    Values(Vec<PgSetValue>),
    /// RESET and SET ... TO DEFAULT.
    Default,
    /// SET ... FROM CURRENT, which keeps the current value.
    Current,
}

#[derive(Clone)]
pub enum PgSetValue {
    Identifier(String),
    StringLiteral(String),
    Number(String),
    Bool(bool),
    RawSql(String),
    Null,
}

impl PgSetValue {
    fn from_node(node: &pg_query::protobuf::Node) -> Option<Self> {
        use pg_query::protobuf::{a_const::Val, node::Node};

        match &node.node {
            Some(Node::Integer(i)) => Some(Self::Number(i.ival.to_string())),
            Some(Node::Float(f)) => Some(Self::Number(f.fval.clone())),
            Some(Node::String(s)) => Some(Self::Identifier(s.sval.clone())),
            Some(Node::AConst(a_const)) => {
                if a_const.isnull {
                    return Some(Self::Null);
                }

                match a_const.val.as_ref()? {
                    Val::Ival(i) => Some(Self::Number(i.ival.to_string())),
                    Val::Fval(f) => Some(Self::Number(f.fval.clone())),
                    Val::Sval(s) => Some(Self::StringLiteral(s.sval.clone())),
                    Val::Boolval(b) => Some(Self::Bool(b.boolval)),
                    Val::Bsval(_) => deparse_default_expr(node).map(Self::RawSql),
                }
            }
            _ => deparse_default_expr(node).map(Self::RawSql),
        }
    }

    pub fn to_sql_string(&self) -> String {
        match self {
            PgSetValue::Identifier(value) => value.clone(),
            PgSetValue::StringLiteral(value) => format!("'{}'", value.replace('\'', "''")),
            PgSetValue::Number(value) => value.clone(),
            PgSetValue::Bool(value) => {
                if *value {
                    "1".to_string()
                } else {
                    "0".to_string()
                }
            }
            PgSetValue::Null => "NULL".to_string(),
            PgSetValue::RawSql(value) => value.clone(),
        }
    }

    pub fn as_search_path_name(&self) -> Option<&str> {
        match self {
            PgSetValue::Identifier(value) => Some(value),
            PgSetValue::StringLiteral(value) => Some(value),
            _ => None,
        }
    }
}

/// Extracted SHOW statement: `SHOW name`
pub struct PgShowStmt {
    pub name: String,
}

/// Whether a parsed statement is one PostgreSQL still accepts inside an
/// aborted transaction block: COMMIT/END, ROLLBACK/ABORT, or ROLLBACK TO
/// SAVEPOINT (`IsTransactionExitStmt` in PostgreSQL's postgres.c).
/// PostgreSQL's list also has PREPARE TRANSACTION; it is left out here
/// deliberately while two-phase commit is unsupported.
pub fn is_tx_exit_stmt(parse_result: &ParseResult) -> bool {
    use pg_query::protobuf::TransactionStmtKind;
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let Some(node) = nodes.first() else {
        return false;
    };
    let NodeRef::TransactionStmt(txn) = &node.0 else {
        return false;
    };
    matches!(
        TransactionStmtKind::try_from(txn.kind),
        Ok(TransactionStmtKind::TransStmtCommit
            | TransactionStmtKind::TransStmtRollback
            | TransactionStmtKind::TransStmtRollbackTo)
    )
}

/// Try to extract a SET, SET ... TO DEFAULT, SET ... FROM CURRENT or RESET
/// statement of one parameter from a PG parse result.
/// Returns None if the statement is not one of those.
pub fn try_extract_set(parse_result: &ParseResult) -> Option<PgSetStmt> {
    use pg_query::{protobuf::VariableSetKind, NodeRef};

    if parse_result.protobuf.nodes().is_empty() {
        return None;
    }

    let node = &parse_result.protobuf.nodes()[0];
    let set_stmt = match &node.0 {
        NodeRef::VariableSetStmt(s) => s,
        _ => return None,
    };

    let to = match VariableSetKind::try_from(set_stmt.kind).ok()? {
        VariableSetKind::VarSetValue => PgSetTo::Values(
            set_stmt
                .args
                .iter()
                .map(PgSetValue::from_node)
                .collect::<Option<Vec<_>>>()?,
        ),
        VariableSetKind::VarSetDefault | VariableSetKind::VarReset => PgSetTo::Default,
        VariableSetKind::VarSetCurrent => PgSetTo::Current,
        _ => return None,
    };

    Some(PgSetStmt {
        name: set_stmt.name.clone(),
        to,
        is_local: set_stmt.is_local,
    })
}

/// Returns true if the parse result is a RESET ALL statement.
fn is_reset_all(parse_result: &ParseResult) -> bool {
    use pg_query::{protobuf::VariableSetKind, NodeRef};

    matches!(
        parse_result.protobuf.nodes().first().map(|node| &node.0),
        Some(NodeRef::VariableSetStmt(stmt)) if stmt.kind == VariableSetKind::VarResetAll as i32
    )
}

/// The table names of a LOCK statement, each split into parts. None for other statements.
pub fn lock_table_names(parse_result: &ParseResult) -> Option<Vec<Vec<String>>> {
    let Some((pg_query::NodeRef::LockStmt(lock), ..)) =
        parse_result.protobuf.nodes().first().cloned()
    else {
        return None;
    };
    Some(
        lock.relations
            .iter()
            .filter_map(|node| match &node.node {
                Some(pg_query::protobuf::node::Node::RangeVar(rv)) if rv.catalogname.is_empty() => {
                    Some(
                        [&rv.schemaname, &rv.relname]
                            .into_iter()
                            .filter(|part| !part.is_empty())
                            .cloned()
                            .collect(),
                    )
                }
                _ => None,
            })
            .collect(),
    )
}

/// Returns true if the parse result is a DISCARD ALL statement.
fn is_discard_all(parse_result: &ParseResult) -> bool {
    use pg_query::{protobuf::DiscardMode, NodeRef};

    matches!(
        parse_result.protobuf.nodes().first().map(|node| &node.0),
        Some(NodeRef::DiscardStmt(stmt)) if stmt.target == DiscardMode::DiscardAll as i32
    )
}

fn check_transaction_options(
    options: &[pg_query::protobuf::Node],
    read_only_allowed: bool,
) -> Result<(), ParseError> {
    for opt in options {
        let Some(pg_query::protobuf::node::Node::DefElem(def)) = &opt.node else {
            return Err(ParseError::not_supported("transaction option"));
        };
        let arg_is_zero = matches!(
            def.arg.as_ref().and_then(|n| n.node.as_ref()),
            Some(pg_query::protobuf::node::Node::AConst(pg_query::protobuf::AConst {
                val: Some(pg_query::protobuf::a_const::Val::Ival(i)),
                ..
            })) if i.ival == 0
        );
        match def.defname.as_str() {
            "transaction_isolation" => {
                let level = match def.arg.as_ref().and_then(|n| n.node.as_ref()) {
                    Some(pg_query::protobuf::node::Node::AConst(pg_query::protobuf::AConst {
                        val: Some(pg_query::protobuf::a_const::Val::Sval(s)),
                        ..
                    })) => s.sval.to_lowercase(),
                    _ => {
                        return Err(ParseError::not_supported(
                            "this transaction isolation level",
                        ))
                    }
                };
                if level != "repeatable read" {
                    return Err(ParseError::not_supported(format!(
                        "ISOLATION LEVEL {} (Turso transactions are snapshot isolation, \
                         i.e. REPEATABLE READ)",
                        level.to_uppercase()
                    )));
                }
            }
            "transaction_deferrable" if !arg_is_zero => {
                return Err(ParseError::not_supported("a DEFERRABLE transaction"));
            }
            "transaction_read_only" if !arg_is_zero && !read_only_allowed => {
                return Err(ParseError::not_supported("a READ ONLY transaction"));
            }
            "transaction_deferrable" | "transaction_read_only" => {}
            other => {
                return Err(ParseError::not_supported(format!(
                    "transaction option {other}"
                )))
            }
        }
    }
    Ok(())
}

fn check_set_transaction(parse_result: &ParseResult) -> Result<bool, ParseError> {
    use pg_query::{protobuf::VariableSetKind, NodeRef};

    match parse_result.protobuf.nodes().first().map(|node| &node.0) {
        Some(NodeRef::VariableSetStmt(stmt))
            if stmt.kind == VariableSetKind::VarSetMulti as i32
                && stmt.name.eq_ignore_ascii_case("transaction") =>
        {
            check_transaction_options(&stmt.args, true)?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Whether PostgreSQL takes a snapshot to run the statement, which is what
/// counts as a transaction's first query and blocks a later switch to READ
/// WRITE. Transaction control, LOCK, SET, and SHOW run without one;
/// everything else gets a snapshot when it executes, including utility
/// statements like COMMENT ON.
pub fn execution_takes_snapshot(parse_result: &ParseResult) -> bool {
    use pg_query::NodeRef;

    !matches!(
        parse_result.protobuf.nodes().first().map(|n| &n.0),
        Some(
            NodeRef::TransactionStmt(_)
                | NodeRef::LockStmt(_)
                | NodeRef::VariableSetStmt(_)
                | NodeRef::VariableShowStmt(_)
        )
    )
}

/// The access mode a SET TRANSACTION statement names: Some(true) for READ
/// ONLY, Some(false) for READ WRITE, None when the statement is not SET
/// TRANSACTION or names no access mode.
pub fn set_transaction_access_mode(parse_result: &ParseResult) -> Option<bool> {
    use pg_query::{protobuf::VariableSetKind, NodeRef};

    let nodes = parse_result.protobuf.nodes();
    let Some(NodeRef::VariableSetStmt(stmt)) = nodes.first().map(|n| &n.0) else {
        return None;
    };
    if stmt.kind != VariableSetKind::VarSetMulti as i32
        || !stmt.name.eq_ignore_ascii_case("transaction")
    {
        return None;
    }
    last_access_mode_option(&stmt.args)
}

/// The access mode set by a list of transaction options: Some(true) for READ
/// ONLY, Some(false) for READ WRITE, None when no access-mode option appears.
/// PostgreSQL applies the LAST access-mode option when multiple are given,
/// e.g. BEGIN READ ONLY, READ WRITE is READ WRITE.
fn last_access_mode_option(options: &[pg_query::protobuf::Node]) -> Option<bool> {
    use pg_query::protobuf::node::Node;

    options
        .iter()
        .filter_map(|opt| {
            let Node::DefElem(def) = opt.node.as_ref()? else {
                return None;
            };
            if def.defname != "transaction_read_only" {
                return None;
            }
            Some(!matches!(
                def.arg.as_ref().and_then(|n| n.node.as_ref()),
                Some(Node::AConst(pg_query::protobuf::AConst {
                    val: Some(pg_query::protobuf::a_const::Val::Ival(i)),
                    ..
                })) if i.ival == 0
            ))
        })
        .next_back()
}

/// The byte offset of the table name in a CREATE TABLE statement that names
/// its table without a schema. None for temporary tables and for other
/// statements.
pub fn unqualified_create_table_name_location(parse_result: &ParseResult) -> Option<usize> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let NodeRef::CreateStmt(create) = &nodes.first()?.0 else {
        return None;
    };
    let relation = create.relation.as_ref()?;
    if !relation.schemaname.is_empty() || relation.relpersistence == "t" {
        return None;
    }
    Some(relation.location as usize)
}

/// The name that the translation gives the table of a CREATE TABLE IF NOT
/// EXISTS statement, for core to say whether the statement does nothing.
/// None for other statements, for CREATE TEMPORARY TABLE, which the
/// translation refuses, and for a name that the translation refuses.
pub fn create_table_if_not_exists_name(parse_result: &ParseResult) -> Option<ast::QualifiedName> {
    use pg_query::protobuf::node::Node;

    let Some(Node::CreateStmt(create)) = parse_result
        .protobuf
        .stmts
        .first()
        .and_then(|raw| raw.stmt.as_ref())
        .and_then(|stmt| stmt.node.as_ref())
    else {
        return None;
    };
    let relation = create.relation.as_ref()?;
    if !create.if_not_exists || relation.relpersistence == "t" {
        return None;
    }
    PostgreSQLTranslator::new()
        .qualified_name_from_range_var(relation)
        .ok()
}

/// For a CREATE INDEX statement without an index name, the name PostgreSQL
/// chooses and the byte offset of the `ON` keyword, where the name goes in
/// the statement text. The name is `<table>_<columns>_idx`, with a number
/// after `idx` while `name_is_taken(schema, table, name)` says some relation already
/// has the name. The columns have the names of [index_column_names]. None
/// for other statements.
pub fn unnamed_index_name<E>(
    sql: &str,
    parse_result: &ParseResult,
    mut name_is_taken: impl FnMut(Option<&str>, &str, &str) -> Result<bool, E>,
) -> Result<Option<(usize, String)>, E> {
    use pg_query::protobuf::node::Node;

    let Some(Node::IndexStmt(index)) = parse_result
        .protobuf
        .stmts
        .first()
        .and_then(|raw| raw.stmt.as_ref())
        .and_then(|stmt| stmt.node.as_ref())
    else {
        return Ok(None);
    };
    if !index.idxname.is_empty() {
        return Ok(None);
    }
    let Some(relation) = &index.relation else {
        return Ok(None);
    };
    let table = relation.relname.clone();
    let schema = (!relation.schemaname.is_empty()).then_some(relation.schemaname.as_str());

    let columns = index_column_names(index).join("_");
    let name = available_object_name(&table, Some(&columns), "idx", |name| {
        name_is_taken(schema, &table, name)
    })?;
    let tokens = pg_query::scan(sql)
        .expect("a statement that parses also scans")
        .tokens;
    let relation = usize::try_from(relation.location).expect("a table of a statement has a place");
    let on_location = tokens[on_keyword_of_create_index(&tokens, relation)].start;
    Ok(Some((on_location as usize, name)))
}

/// The index in `tokens` of the `ON` before the table. `relation` is the table's byte offset.
pub(crate) fn on_keyword_of_create_index(
    tokens: &[pg_query::protobuf::ScanToken],
    relation: usize,
) -> usize {
    tokens
        .iter()
        .rposition(|token| {
            token.token == pg_query::protobuf::Token::On as i32 && (token.start as usize) < relation
        })
        .expect("CREATE INDEX has ON before its table")
}

/// Port of `ChooseIndexColumnNames` (indexcmds.c).
pub(crate) fn index_column_names(index: &pg_query::protobuf::IndexStmt) -> Vec<String> {
    use pg_query::protobuf::node::Node;

    let mut column_names: Vec<String> = Vec::new();
    for param in index
        .index_params
        .iter()
        .chain(&index.index_including_params)
    {
        let Some(Node::IndexElem(elem)) = &param.node else {
            continue;
        };
        let name = if elem.name.is_empty() {
            match elem.expr.as_deref().and_then(derived_column_name) {
                Some(ColumnName::Known(name)) => name,
                // PostgreSQL refuses a subquery in an index expression.
                Some(ColumnName::OfStarSubquery) | None => "expr".to_string(),
            }
        } else {
            elem.name.clone()
        };
        let mut unique_name = name.clone();
        let mut number = 0;
        while column_names.contains(&unique_name) {
            number += 1;
            let suffix = number.to_string();
            let prefix = char_boundary_prefix(&name, MAX_IDENTIFIER_BYTES - suffix.len());
            unique_name = format!("{prefix}{suffix}");
        }
        column_names.push(unique_name);
    }
    column_names
}

/// PostgreSQL keeps only the first 63 bytes (NAMEDATALEN - 1) of an
/// identifier, and refuses an enum label longer than that.
const MAX_IDENTIFIER_BYTES: usize = 63;

/// `s` cut to the longest identifier, at the end of a character.
pub fn clip_to_identifier_length(s: &str) -> &str {
    char_boundary_prefix(s, MAX_IDENTIFIER_BYTES)
}

/// Chooses a generated relation name, adding a suffix until the namespace
/// accepts it. Rebuild each candidate so the suffix fits in the identifier limit.
pub fn available_object_name<E>(
    table: &str,
    columns: Option<&str>,
    label: &str,
    mut is_taken: impl FnMut(&str) -> Result<bool, E>,
) -> Result<String, E> {
    let mut name = make_object_name(table, columns, label);
    let mut number = 0;
    while is_taken(&name)? {
        number += 1;
        name = make_object_name(table, columns, &format!("{label}{number}"));
    }
    Ok(name)
}

/// PostgreSQL's makeObjectName: `<table>_<columns>_<label>`, omitting the
/// column part for primary keys. Shorten the longer part first, preserving
/// the label and UTF-8 boundaries, so the name can be referred to again.
pub fn make_object_name(table: &str, columns: Option<&str>, label: &str) -> String {
    let available = MAX_IDENTIFIER_BYTES - label.len() - 1 - usize::from(columns.is_some());
    let (mut table_len, mut columns_len) = (table.len(), columns.map_or(0, str::len));
    while table_len + columns_len > available {
        if table_len > columns_len {
            table_len -= 1;
        } else {
            columns_len -= 1;
        }
    }
    let table = char_boundary_prefix(table, table_len);
    match columns {
        Some(columns) => format!(
            "{table}_{}_{label}",
            char_boundary_prefix(columns, columns_len)
        ),
        None => format!("{table}_{label}"),
    }
}

/// The longest prefix of `s` that has at most `max_len` bytes and does not
/// split a character.
fn char_boundary_prefix(s: &str, max_len: usize) -> &str {
    let mut len = max_len.min(s.len());
    while !s.is_char_boundary(len) {
        len -= 1;
    }
    &s[..len]
}

/// Try to extract a SHOW statement from a PG parse result.
/// Returns None if the statement is not a SHOW.
fn try_extract_show(parse_result: &ParseResult) -> Option<PgShowStmt> {
    use pg_query::NodeRef;

    if parse_result.protobuf.nodes().is_empty() {
        return None;
    }

    let node = &parse_result.protobuf.nodes()[0];
    let show_stmt = match &node.0 {
        NodeRef::VariableShowStmt(s) => s,
        _ => return None,
    };

    Some(PgShowStmt {
        name: show_stmt.name.clone(),
    })
}

#[derive(Debug, Clone)]
pub struct PgCreateSchemaStmt {
    pub name: String,
    pub if_not_exists: bool,
    /// The statements written after the schema name, with their objects
    /// placed in the new schema, in the order PostgreSQL runs them.
    pub elements: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PgDropSchemaStmt {
    pub name: String,
    pub if_exists: bool,
    pub cascade: bool,
}

/// Try to extract a CREATE SCHEMA statement from pg_query parse output.
fn try_extract_create_schema(
    parse_result: &ParseResult,
) -> Result<Option<PgCreateSchemaStmt>, ParseError> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    if nodes.is_empty() {
        return Ok(None);
    }
    let NodeRef::CreateSchemaStmt(cs) = &nodes[0].0 else {
        return Ok(None);
    };
    if cs.authrole.is_some() {
        return Err(ParseError::not_supported("CREATE SCHEMA ... AUTHORIZATION"));
    }
    Ok(Some(PgCreateSchemaStmt {
        if_not_exists: cs.if_not_exists,
        name: cs.schemaname.clone(),
        elements: create_schema_elements(&cs.schema_elts, &cs.schemaname)?,
    }))
}

/// The SQL of each statement embedded in CREATE SCHEMA, like PostgreSQL's
/// transformCreateSchemaStmtElements(): an object named without a schema
/// goes to the new schema, an object named with another schema is an error,
/// and the statements run grouped by kind, so that a view can come before
/// the table it reads.
fn create_schema_elements(
    elements: &[pg_query::protobuf::Node],
    schema: &str,
) -> Result<Vec<String>, ParseError> {
    use pg_query::NodeEnum;

    let mut elements = elements
        .iter()
        .map(|element| {
            let mut element = element
                .node
                .clone()
                .expect("CREATE SCHEMA elements are statements");
            let (order, relation) = match &mut element {
                NodeEnum::CreateSeqStmt(stmt) => (0, stmt.sequence.as_mut()),
                NodeEnum::CreateStmt(stmt) => (1, stmt.relation.as_mut()),
                NodeEnum::ViewStmt(stmt) => (2, stmt.view.as_mut()),
                NodeEnum::IndexStmt(stmt) => (3, stmt.relation.as_mut()),
                NodeEnum::CreateTrigStmt(stmt) => (4, stmt.relation.as_mut()),
                NodeEnum::GrantStmt(_) => (5, None),
                other => unreachable!("CREATE SCHEMA cannot contain {other:?}"),
            };
            if let Some(relation) = relation {
                if relation.schemaname.is_empty() {
                    relation.schemaname = schema.to_string();
                } else if relation.schemaname != schema {
                    return Err(ParseError::sqlstate(ERRCODE_INVALID_SCHEMA_DEFINITION, format!(
                            "CREATE specifies a schema ({}) different from the one being created ({schema})",
                            relation.schemaname
                        )));
                }
            }
            let sql = element
                .deparse(pg_query::DeparseOptions::default())
                .map_err(|e| ParseError::sqlstate(ERRCODE_FEATURE_NOT_SUPPORTED, e.to_string()))?;
            Ok((order, sql))
        })
        .collect::<Result<Vec<_>, ParseError>>()?;
    elements.sort_by_key(|(order, _)| *order);
    Ok(elements.into_iter().map(|(_, sql)| sql).collect())
}

/// Try to extract a DROP SCHEMA statement from pg_query parse output.
fn try_extract_drop_schema(parse_result: &ParseResult) -> Option<PgDropSchemaStmt> {
    use pg_query::protobuf::{DropBehavior, ObjectType};
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    if nodes.is_empty() {
        return None;
    }
    let NodeRef::DropStmt(drop) = &nodes[0].0 else {
        return None;
    };
    let remove_type = ObjectType::try_from(drop.remove_type).ok()?;
    if remove_type != ObjectType::ObjectSchema {
        return None;
    }

    if drop.objects.len() != 1 {
        return None;
    }
    // Extract schema name from first object (String node)
    let obj = drop.objects.first()?;
    let obj_node = obj.node.as_ref()?;
    let name = match obj_node.to_ref() {
        NodeRef::String(s) => s.sval.clone(),
        _ => return None,
    };

    let cascade = DropBehavior::try_from(drop.behavior).ok() == Some(DropBehavior::DropCascade);

    Some(PgDropSchemaStmt {
        name,
        if_exists: drop.missing_ok,
        cascade,
    })
}

/// DROP TABLE, DROP VIEW or DROP MATERIALIZED VIEW that names several
/// relations or has CASCADE. The frontend runs it as one DROP statement for
/// each relation it drops.
#[derive(Debug, Clone)]
pub struct PgDropRelationsStmt {
    /// `TABLE`, `VIEW` or `MATERIALIZED VIEW`.
    pub kind: &'static str,
    /// The parts of each name: the relation, or its schema and the relation.
    pub names: Vec<Vec<String>>,
    pub if_exists: bool,
    pub cascade: bool,
}

/// The DROP statement of `parse_result` when the frontend runs it as several
/// statements: a DROP of tables or views with CASCADE or with several names.
fn try_extract_drop_relations(parse_result: &ParseResult) -> Option<PgDropRelationsStmt> {
    use pg_query::protobuf::{DropBehavior, ObjectType};
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let NodeRef::DropStmt(drop) = &nodes.first()?.0 else {
        return None;
    };
    let kind = match ObjectType::try_from(drop.remove_type).ok()? {
        ObjectType::ObjectTable => "TABLE",
        ObjectType::ObjectView => "VIEW",
        ObjectType::ObjectMatview => "MATERIALIZED VIEW",
        _ => return None,
    };
    let cascade = DropBehavior::try_from(drop.behavior).ok() == Some(DropBehavior::DropCascade);
    if !cascade && drop.objects.len() < 2 {
        return None;
    }
    let names = drop
        .objects
        .iter()
        .map(|object| match object.node.as_ref()?.to_ref() {
            NodeRef::List(list) => list
                .items
                .iter()
                .map(|part| match part.node.as_ref()?.to_ref() {
                    NodeRef::String(part) => Some(part.sval.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(PgDropRelationsStmt {
        kind,
        names,
        if_exists: drop.missing_ok,
        cascade,
    })
}

/// TRUNCATE that names several tables. The frontend runs one TRUNCATE per
/// table, in the order written.
#[derive(Debug, Clone)]
pub struct PgTruncateStmt {
    /// The parts of each name: the table, or its schema and the table.
    pub names: Vec<Vec<String>>,
}

/// Extracts a TRUNCATE of several tables for the frontend to run.
fn try_extract_truncate(parse_result: &ParseResult) -> Result<Option<PgTruncateStmt>, ParseError> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::TruncateStmt(truncate), ..)) = nodes.first() else {
        return Ok(None);
    };
    if truncate.relations.len() < 2 {
        return Ok(None);
    }
    check_truncate_options(truncate)?;
    let mut names = Vec::with_capacity(truncate.relations.len());
    for node in &truncate.relations {
        let Some(pg_query::protobuf::node::Node::RangeVar(rv)) = &node.node else {
            return Err(ParseError::internal_error("TRUNCATE: missing table name"));
        };
        if !rv.catalogname.is_empty() {
            return Err(ParseError::not_supported("a cross-database reference"));
        }
        let mut parts = Vec::with_capacity(2);
        if !rv.schemaname.is_empty() {
            parts.push(rv.schemaname.clone());
        }
        parts.push(rv.relname.clone());
        names.push(parts);
    }
    Ok(Some(PgTruncateStmt { names }))
}

fn check_truncate_options(truncate: &pg_query::protobuf::TruncateStmt) -> Result<(), ParseError> {
    if truncate.restart_seqs {
        return Err(
            ParseError::not_supported("TRUNCATE ... RESTART IDENTITY").with_hint(
                "Run TRUNCATE, then run SELECT setval('seq', 1, false) for each sequence the table's columns own (use its start value if that is not 1).",
            ),
        );
    }
    if truncate.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32 {
        return Err(ParseError::not_supported("TRUNCATE ... CASCADE").with_hint(
            "Remove CASCADE, and list the referencing tables in the same TRUNCATE statement.",
        ));
    }
    Ok(())
}

/// A REFRESH MATERIALIZED VIEW statement. Turso materialized views are live
/// (auto-updating), so REFRESH does nothing.
#[derive(Debug, Clone)]
pub struct PgRefreshMatviewStmt {
    /// The name of the materialized view, as written.
    pub name: String,
}

/// Extracts a REFRESH MATERIALIZED VIEW statement.
fn try_extract_refresh_matview(
    parse_result: &ParseResult,
) -> Result<Option<PgRefreshMatviewStmt>, ParseError> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    if nodes.is_empty() {
        return Ok(None);
    }
    let NodeRef::RefreshMatViewStmt(refresh) = &nodes[0].0 else {
        return Ok(None);
    };
    if refresh.skip_data {
        return Err(ParseError::not_supported(
            "REFRESH MATERIALIZED VIEW ... WITH NO DATA",
        ));
    }
    let name = refresh
        .relation
        .as_ref()
        .map(|relation| relation.relname.clone())
        .unwrap_or_default();
    Ok(Some(PgRefreshMatviewStmt { name }))
}

/// Returns true if the parse result is a DROP MATERIALIZED VIEW statement.
/// It translates to the same DROP VIEW as DROP VIEW does.
pub fn is_drop_matview(parse_result: &ParseResult) -> bool {
    use pg_query::protobuf::ObjectType;
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    if nodes.is_empty() {
        return false;
    }
    matches!(
        &nodes[0].0,
        NodeRef::DropStmt(drop) if drop.remove_type == ObjectType::ObjectMatview as i32
    )
}

/// A GRANT or REVOKE statement on tables, sequences or schemas. The
/// frontend checks that its objects and roles exist, expands `ALL TABLES IN
/// SCHEMA` and `ALL SEQUENCES IN SCHEMA`, and hands the engine a statement
/// that changes the privileges stored with each relation or schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgGrantStmt {
    /// `REVOKE ... FROM roles` rather than `GRANT ... TO roles`.
    pub revoke: bool,
    /// The privileges, each with the columns that it is on, such as
    /// `SELECT (a, b)`. Only a privilege on tables can have columns.
    pub privileges: Vec<ast::AccessPrivilege>,
    /// `ON SEQUENCE` or `ON ALL SEQUENCES IN SCHEMA` rather than tables.
    pub on_sequences: bool,
    pub tables: PgGrantTables,
    pub roles: Vec<PgGrantee>,
}

/// The relations of a GRANT or REVOKE statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgGrantTables {
    /// `ON [TABLE] t, s.u`: the names the tables have in the engine, as for
    /// any other statement, so that `pg_catalog.pg_class` names the catalog
    /// table.
    Named(Vec<ast::QualifiedName>),
    /// `ON ALL TABLES IN SCHEMA s, ...`: the schemas.
    AllInSchemas(Vec<String>),
    /// `ON SCHEMA s, ...`: the schemas themselves.
    Schemas(Vec<String>),
}

/// A role that a GRANT gives privileges to or a REVOKE takes them from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgGrantee {
    /// `PUBLIC`, every role.
    Public,
    /// `CURRENT_ROLE` or `CURRENT_USER`: the role the session runs as now.
    CurrentRole,
    /// `SESSION_USER`: the role the session logged in as.
    SessionUser,
    /// A role by name.
    Role(String),
}

impl PgGrantee {
    /// The grantee as the engine's GRANT names it.
    pub fn to_ast(&self) -> ast::Grantee {
        match self {
            PgGrantee::Public => ast::Grantee::Public,
            PgGrantee::CurrentRole => ast::Grantee::Role(ast::RoleSpec::CurrentRole),
            PgGrantee::SessionUser => ast::Grantee::Role(ast::RoleSpec::SessionUser),
            PgGrantee::Role(name) => ast::Grantee::Role(ast::RoleSpec::Name(name.clone())),
        }
    }
}

/// Extracts a GRANT or REVOKE statement on tables, sequences or schemas.
/// Only privileges on relations, on their columns and on schemas are stored,
/// so other objects, grant options and `GRANTED BY` are rejected rather than
/// reported as done. `RESTRICT` and `CASCADE` are accepted: without grant options no
/// privilege depends on another, so both revoke the same.
fn try_extract_grant(parse_result: &ParseResult) -> Result<Option<PgGrantStmt>, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::{GrantTargetType, ObjectType, RoleSpecType};
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::GrantStmt(grant), ..)) = nodes.first() else {
        return Ok(None);
    };
    let statement = if grant.is_grant { "GRANT" } else { "REVOKE" };
    let on_schemas = grant.objtype == ObjectType::ObjectSchema as i32;
    let on_sequences = if grant.objtype == ObjectType::ObjectSequence as i32 {
        true
    } else if grant.objtype == ObjectType::ObjectTable as i32 || on_schemas {
        false
    } else {
        return Err(ParseError::not_supported(format!(
            "{statement} on objects other than tables, sequences and schemas"
        )));
    };
    // As in PostgreSQL, only a statement on tables can have privileges on
    // columns.
    let columns_allowed = !on_schemas && !on_sequences;
    let mut privileges: Vec<ast::AccessPrivilege> = Vec::new();
    // pg_query gives `ALL [PRIVILEGES]` as no privileges.
    if grant.privileges.is_empty() {
        privileges.push(ast::Privilege::All.into());
    }
    for privilege in &grant.privileges {
        let Some(Node::AccessPriv(privilege)) = &privilege.node else {
            return Err(ParseError::internal_error(format!(
                "{statement}: unexpected privilege node"
            )));
        };
        if privilege.cols.is_empty() {
            let privilege = if on_schemas {
                schema_privilege(&privilege.priv_name)?
            } else {
                relation_privilege(&privilege.priv_name, on_sequences)?
            };
            privileges.push(privilege.into());
            continue;
        }
        if !columns_allowed {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_GRANT_OPERATION,
                "column privileges are only valid for relations",
            ));
        }
        let columns = privilege
            .cols
            .iter()
            .map(|column| match &column.node {
                Some(Node::String(column)) => Ok(ast::Name::exact(column.sval.clone())),
                _ => Err(ParseError::internal_error(format!(
                    "{statement}: unexpected column node"
                ))),
            })
            .collect::<Result<_, _>>()?;
        privileges.push(ast::AccessPrivilege {
            // pg_query gives `ALL [PRIVILEGES] (columns)` as no name.
            privilege: if privilege.priv_name.is_empty() {
                ast::Privilege::All
            } else {
                relation_privilege(&privilege.priv_name, false)?
            },
            columns,
        });
    }
    if grant.grant_option {
        return Err(ParseError::not_supported(if grant.is_grant {
            "GRANT ... WITH GRANT OPTION"
        } else {
            "REVOKE GRANT OPTION FOR"
        }));
    }
    if grant.grantor.is_some() {
        return Err(ParseError::not_supported(format!(
            "{statement} ... GRANTED BY"
        )));
    }
    let tables = match GrantTargetType::try_from(grant.targtype) {
        Ok(GrantTargetType::AclTargetObject) if on_schemas => PgGrantTables::Schemas(
            grant
                .objects
                .iter()
                .map(|object| match &object.node {
                    Some(Node::String(schema)) => Ok(schema.sval.clone()),
                    _ => Err(ParseError::internal_error(format!(
                        "{statement}: unexpected schema node"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        ),
        Ok(GrantTargetType::AclTargetObject) => PgGrantTables::Named(
            grant
                .objects
                .iter()
                .map(|object| match &object.node {
                    Some(Node::RangeVar(table)) => {
                        PostgreSQLTranslator::new().qualified_name_from_range_var(table)
                    }
                    _ => Err(ParseError::internal_error(format!(
                        "{statement}: unexpected table node"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        ),
        Ok(GrantTargetType::AclTargetAllInSchema) => PgGrantTables::AllInSchemas(
            grant
                .objects
                .iter()
                .map(|object| match &object.node {
                    Some(Node::String(schema)) => Ok(schema.sval.clone()),
                    _ => Err(ParseError::internal_error(format!(
                        "{statement}: unexpected schema node"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => {
            return Err(ParseError::not_supported(format!(
                "{statement} on objects other than tables, sequences and schemas"
            )))
        }
    };
    let roles = grant
        .grantees
        .iter()
        .map(|grantee| {
            let Some(Node::RoleSpec(role)) = &grantee.node else {
                return Err(ParseError::internal_error(format!(
                    "{statement}: unexpected role node"
                )));
            };
            match RoleSpecType::try_from(role.roletype) {
                Ok(RoleSpecType::RolespecPublic) => Ok(PgGrantee::Public),
                Ok(RoleSpecType::RolespecCurrentRole | RoleSpecType::RolespecCurrentUser) => {
                    Ok(PgGrantee::CurrentRole)
                }
                Ok(RoleSpecType::RolespecSessionUser) => Ok(PgGrantee::SessionUser),
                Ok(RoleSpecType::RolespecCstring) => Ok(PgGrantee::Role(role.rolename.clone())),
                _ => Err(ParseError::internal_error(format!(
                    "{statement}: unknown role kind"
                ))),
            }
        })
        .collect::<Result<_, _>>()?;
    Ok(Some(PgGrantStmt {
        revoke: !grant.is_grant,
        privileges,
        on_sequences,
        tables,
        roles,
    }))
}

/// The privilege on tables, or on sequences when `on_sequences` is set, that
/// `name` names, which pg_query gives in lower case. USAGE is accepted on
/// tables too, since `ON TABLE` can name a sequence; the frontend refuses it
/// for each relation that is not one.
fn relation_privilege(name: &str, on_sequences: bool) -> Result<ast::Privilege, ParseError> {
    let privilege = match (name, on_sequences) {
        ("select", _) => Some(ast::Privilege::Select),
        ("update", _) => Some(ast::Privilege::Update),
        ("usage", _) => Some(ast::Privilege::Usage),
        ("insert", false) => Some(ast::Privilege::Insert),
        ("delete", false) => Some(ast::Privilege::Delete),
        ("truncate", false) => Some(ast::Privilege::Truncate),
        ("references", false) => Some(ast::Privilege::References),
        ("trigger", false) => Some(ast::Privilege::Trigger),
        ("maintain", false) => Some(ast::Privilege::Maintain),
        _ => None,
    };
    privilege.ok_or_else(|| {
        ParseError::sqlstate(
            ERRCODE_INVALID_GRANT_OPERATION,
            format!(
                "invalid privilege type {} for {}",
                name.to_uppercase(),
                if on_sequences { "sequence" } else { "table" }
            ),
        )
    })
}

/// The privilege on schemas that `name` names, which pg_query gives in
/// lower case. A schema has USAGE and CREATE only, and PostgreSQL names
/// TEMPORARY `TEMP` in the error.
fn schema_privilege(name: &str) -> Result<ast::Privilege, ParseError> {
    match name {
        "usage" => Ok(ast::Privilege::Usage),
        "create" => Ok(ast::Privilege::Create),
        _ => Err(ParseError::sqlstate(
            ERRCODE_INVALID_GRANT_OPERATION,
            format!(
                "invalid privilege type {} for schema",
                match name {
                    "temporary" | "temp" => "TEMP".to_string(),
                    other => other.to_uppercase(),
                }
            ),
        )),
    }
}

/// A COMMENT ON statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCommentOnStmt {
    pub object: PgCommentObject,
    /// The comment, or None when the statement removes it: `IS NULL` and
    /// `IS ''` both do.
    pub comment: Option<String>,
}

/// What a COMMENT ON statement comments on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgCommentObject {
    /// A relation, of the kind the statement says it is.
    Relation {
        kind: ast::RelationKind,
        schema: Option<String>,
        name: String,
    },
    Column {
        schema: Option<String>,
        table: String,
        column: String,
    },
    Schema(String),
    Extension(String),
    Function(PgFunctionTarget),
    /// A kind of object whose comments are not stored, named as the
    /// statement names it, such as `TYPE`.
    Unsupported(&'static str),
}

/// Extracts a COMMENT ON statement.
fn try_extract_comment_on(parse_result: &ParseResult) -> Option<PgCommentOnStmt> {
    use pg_query::protobuf::ObjectType;
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let NodeRef::CommentStmt(comment) = &nodes.first()?.0 else {
        return None;
    };
    let names = comment
        .object
        .as_ref()
        .and_then(|node| node.node.as_ref())
        .map(comment_object_names)
        .unwrap_or_default();
    let object_type = ObjectType::try_from(comment.objtype).ok();
    let relation_kind = match object_type {
        Some(ObjectType::ObjectTable) => Some(ast::RelationKind::Table),
        Some(ObjectType::ObjectView) => Some(ast::RelationKind::View),
        Some(ObjectType::ObjectMatview) => Some(ast::RelationKind::MaterializedView),
        Some(ObjectType::ObjectIndex) => Some(ast::RelationKind::Index),
        Some(ObjectType::ObjectSequence) => Some(ast::RelationKind::Sequence),
        _ => None,
    };
    let object = match (relation_kind, object_type, names.as_slice()) {
        (Some(kind), _, [name]) => PgCommentObject::Relation {
            kind,
            schema: None,
            name: name.clone(),
        },
        (Some(kind), _, [schema, name]) => PgCommentObject::Relation {
            kind,
            schema: Some(schema.clone()),
            name: name.clone(),
        },
        (None, Some(ObjectType::ObjectColumn), [table, column]) => PgCommentObject::Column {
            schema: None,
            table: table.clone(),
            column: column.clone(),
        },
        (None, Some(ObjectType::ObjectColumn), [schema, table, column]) => {
            PgCommentObject::Column {
                schema: Some(schema.clone()),
                table: table.clone(),
                column: column.clone(),
            }
        }
        (None, Some(ObjectType::ObjectSchema), [schema]) => PgCommentObject::Schema(schema.clone()),
        (None, Some(ObjectType::ObjectExtension), [name]) => {
            PgCommentObject::Extension(name.clone())
        }
        (None, Some(ObjectType::ObjectFunction), [_] | [_, _]) => {
            let Some(pg_query::NodeEnum::ObjectWithArgs(function)) =
                comment.object.as_ref().and_then(|node| node.node.as_ref())
            else {
                return None;
            };
            match function_target(function) {
                Ok(target) => PgCommentObject::Function(target),
                Err(_) => PgCommentObject::Unsupported("FUNCTION"),
            }
        }
        _ => PgCommentObject::Unsupported(match object_type {
            Some(ObjectType::ObjectType) => "TYPE",
            Some(ObjectType::ObjectDomain) => "DOMAIN",
            Some(ObjectType::ObjectFunction) => "FUNCTION",
            Some(ObjectType::ObjectTabconstraint | ObjectType::ObjectDomconstraint) => "CONSTRAINT",
            Some(ObjectType::ObjectDatabase) => "DATABASE",
            Some(ObjectType::ObjectRole) => "ROLE",
            Some(ObjectType::ObjectTrigger) => "TRIGGER",
            Some(ObjectType::ObjectPolicy) => "POLICY",
            Some(ObjectType::ObjectColumn) => "COLUMN with a database name",
            Some(
                ObjectType::ObjectTable
                | ObjectType::ObjectView
                | ObjectType::ObjectMatview
                | ObjectType::ObjectIndex
                | ObjectType::ObjectSequence,
            ) => "a relation with a database name",
            _ => "this kind of object",
        }),
    };
    Some(PgCommentOnStmt {
        object,
        comment: (!comment.comment.is_empty()).then(|| comment.comment.clone()),
    })
}

/// The names in the object of a COMMENT ON statement, such as
/// `["s", "t", "a"]` for `COMMENT ON COLUMN s.t.a`.
fn comment_object_names(node: &pg_query::NodeEnum) -> Vec<String> {
    use pg_query::NodeEnum;

    let strings = |items: &[pg_query::protobuf::Node]| {
        items
            .iter()
            .filter_map(|item| match &item.node {
                Some(NodeEnum::String(s)) => Some(s.sval.clone()),
                _ => None,
            })
            .collect()
    };
    match node {
        NodeEnum::String(s) => vec![s.sval.clone()],
        NodeEnum::List(list) => strings(&list.items),
        NodeEnum::TypeName(type_name) => strings(&type_name.names),
        NodeEnum::ObjectWithArgs(function) => strings(&function.objname),
        _ => Vec::new(),
    }
}

/// Extracted COPY FROM statement info for use by the connection layer.
#[derive(Debug, Clone)]
pub struct PgCopyFromStmt {
    pub table_name: String,
    pub schema_name: Option<String>,
    pub columns: Option<Vec<String>>,
    pub filename: String,
    pub delimiter: Option<String>,
    pub header: bool,
    pub null_string: Option<String>,
}

/// Try to extract a COPY FROM file statement from pg_query parse output.
/// Returns None if the statement is not a COPY FROM with a filename.
fn try_extract_copy_from(parse_result: &ParseResult) -> Result<Option<PgCopyFromStmt>, ParseError> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    if nodes.is_empty() {
        return Ok(None);
    }
    let NodeRef::CopyStmt(copy) = &nodes[0].0 else {
        return Ok(None);
    };

    // Only handle COPY FROM with a file path (not STDIN, not COPY TO)
    if !copy.is_from || copy.filename.is_empty() || copy.is_program {
        return Ok(None);
    }
    if copy.where_clause.is_some() {
        return Err(ParseError::not_supported("COPY FROM ... WHERE")
            .with_hint("COPY into a staging table, then INSERT INTO ... SELECT ... WHERE."));
    }

    let Some(relation) = copy.relation.as_ref() else {
        return Ok(None);
    };
    let table_name = relation.relname.clone();
    let schema_name = (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone());

    let columns = if copy.attlist.is_empty() {
        None
    } else {
        Some(extract_key_columns(&copy.attlist)?)
    };

    let mut delimiter = None;
    let mut header = false;
    let mut null_string = None;

    for opt in &copy.options {
        let Some(pg_query::protobuf::node::Node::DefElem(def)) = &opt.node else {
            return Err(ParseError::internal_error("COPY: unexpected option node"));
        };
        match def.defname.as_str() {
            "format" => {
                // Only support text format for now
                let val = copy_string_option(def)?;
                if val.to_lowercase() != "text" {
                    return Err(ParseError::not_supported(format!("COPY FORMAT {val}"))
                        .with_hint("Use FORMAT text."));
                }
            }
            "delimiter" => {
                let val = copy_string_option(def)?;
                if val.len() != 1 {
                    return Err(ParseError::sqlstate(
                        ERRCODE_FEATURE_NOT_SUPPORTED,
                        "COPY delimiter must be a single one-byte character",
                    ));
                }
                delimiter = Some(val);
            }
            "header" => {
                use pg_query::protobuf::node::Node;
                let unsupported = || {
                    ParseError::not_supported("this COPY HEADER value")
                        .with_hint("Use HEADER true; the header line is skipped but not checked.")
                };
                header = match def.arg.as_ref().and_then(|n| n.node.as_ref()) {
                    None => true,
                    Some(Node::Boolean(b)) => b.boolval,
                    Some(Node::Integer(i)) if matches!(i.ival, 0 | 1) => i.ival == 1,
                    Some(Node::String(s)) => match s.sval.to_lowercase().as_str() {
                        "true" | "on" | "1" => true,
                        "false" | "off" | "0" => false,
                        _ => return Err(unsupported()),
                    },
                    _ => return Err(unsupported()),
                };
            }
            "null" => null_string = Some(copy_string_option(def)?),
            "encoding" => {
                let val = copy_string_option(def)?;
                if !matches!(val.to_lowercase().as_str(), "utf8" | "utf-8" | "unicode") {
                    return Err(ParseError::not_supported(format!("COPY ENCODING {val}"))
                        .with_hint("Convert the data to UTF8 and leave out ENCODING."));
                }
            }
            "freeze" => {
                use pg_query::protobuf::node::Node;
                let freeze = match def.arg.as_ref().and_then(|n| n.node.as_ref()) {
                    None => true,
                    Some(Node::Boolean(b)) => b.boolval,
                    Some(Node::Integer(i)) if matches!(i.ival, 0 | 1) => i.ival == 1,
                    Some(Node::String(s)) => {
                        !matches!(s.sval.to_lowercase().as_str(), "false" | "off" | "0")
                    }
                    _ => true,
                };
                if freeze {
                    return Err(
                        ParseError::not_supported("COPY ... FREEZE").with_hint("Remove FREEZE.")
                    );
                }
            }
            other => {
                return Err(ParseError::not_supported(format!(
                    "COPY option {}",
                    other.to_uppercase()
                )))
            }
        }
    }

    Ok(Some(PgCopyFromStmt {
        table_name,
        schema_name,
        columns,
        filename: copy.filename.clone(),
        delimiter,
        header,
        null_string,
    }))
}

/// A statement that the PostgreSQL frontend runs itself instead of
/// translating it: the translator refuses all of these. One variant per kind,
/// so that callers which must decide something for each of them (the
/// frontend runs them, a server classifies them) match it exhaustively and a
/// new kind is a compile error there instead of a statement that falls
/// through.
pub enum FrontendStmt {
    /// SET, SET ... TO DEFAULT, SET ... FROM CURRENT or RESET of one parameter.
    Set(PgSetStmt),
    /// SET TRANSACTION or SET SESSION CHARACTERISTICS AS TRANSACTION.
    SetTransaction,
    Show(PgShowStmt),
    ResetAll,
    DiscardAll,
    CreateSchema(PgCreateSchemaStmt),
    DropSchema(PgDropSchemaStmt),
    DropRelations(PgDropRelationsStmt),
    CreateFunction(Box<PgCreateFunctionStmt>),
    DropFunction(PgDropFunctionStmt),
    CreateTrigger(crate::triggers::PgCreateTriggerStmt),
    DropTrigger(crate::triggers::PgDropTriggerStmt),
    Truncate(PgTruncateStmt),
    RefreshMatview(PgRefreshMatviewStmt),
    CommentOn(PgCommentOnStmt),
    Grant(PgGrantStmt),
    CopyFrom(PgCopyFromStmt),
    CopyTo(crate::copy::CopyToStdout),
    Prepare(crate::prepared::PgPrepareStmt),
    Deallocate(crate::prepared::PgDeallocateStmt),
    /// CREATE TYPE AS ENUM, CREATE DOMAIN, ALTER TYPE or DROP TYPE. The frontend writes the
    /// pg_type rows itself.
    TypeCatalog(crate::type_stmt::PgTypeCatalogStmt),
    /// CREATE EXTENSION or DROP EXTENSION. The frontend writes the catalog rows itself.
    ExtensionCatalog(crate::extension_stmt::PgExtensionCatalogStmt),
}

/// The statement of `parse_result` if the frontend runs it itself, `None` if
/// it is translated.
pub fn frontend_stmt(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<FrontendStmt>, ParseError> {
    if let Some(stmt) = try_extract_create_function(sql, parse_result)? {
        return Ok(Some(FrontendStmt::CreateFunction(Box::new(stmt))));
    }
    if let Some(stmt) = crate::type_stmt::try_extract_type_statement(sql, parse_result)? {
        return Ok(Some(FrontendStmt::TypeCatalog(stmt)));
    }
    if let Some(stmt) = crate::extension_stmt::try_extract_extension_statement(sql, parse_result)? {
        return Ok(Some(FrontendStmt::ExtensionCatalog(stmt)));
    }
    if let Some(stmt) = crate::prepared::try_extract_prepare(parse_result)? {
        return Ok(Some(FrontendStmt::Prepare(stmt)));
    }
    if let Some(stmt) = crate::prepared::try_extract_deallocate(parse_result) {
        return Ok(Some(FrontendStmt::Deallocate(stmt)));
    }
    if let Some(stmt) = try_extract_set(parse_result) {
        return Ok(Some(FrontendStmt::Set(stmt)));
    }
    if check_set_transaction(parse_result)? {
        return Ok(Some(FrontendStmt::SetTransaction));
    }
    if let Some(stmt) = try_extract_show(parse_result) {
        return Ok(Some(FrontendStmt::Show(stmt)));
    }
    if is_reset_all(parse_result) {
        return Ok(Some(FrontendStmt::ResetAll));
    }
    if is_discard_all(parse_result) {
        return Ok(Some(FrontendStmt::DiscardAll));
    }
    if let Some(stmt) = try_extract_create_schema(parse_result)? {
        return Ok(Some(FrontendStmt::CreateSchema(stmt)));
    }
    if let Some(stmt) = try_extract_drop_schema(parse_result) {
        return Ok(Some(FrontendStmt::DropSchema(stmt)));
    }
    if let Some(stmt) = try_extract_drop_function(sql, parse_result)? {
        return Ok(Some(FrontendStmt::DropFunction(stmt)));
    }
    if let Some(stmt) = crate::triggers::try_extract_create_trigger(sql, parse_result)? {
        return Ok(Some(FrontendStmt::CreateTrigger(stmt)));
    }
    if let Some(stmt) = crate::triggers::try_extract_drop_trigger(sql, parse_result)? {
        return Ok(Some(FrontendStmt::DropTrigger(stmt)));
    }
    if let Some(stmt) = try_extract_drop_relations(parse_result) {
        return Ok(Some(FrontendStmt::DropRelations(stmt)));
    }
    if let Some(stmt) = try_extract_truncate(parse_result)? {
        return Ok(Some(FrontendStmt::Truncate(stmt)));
    }
    if let Some(stmt) = try_extract_refresh_matview(parse_result)? {
        return Ok(Some(FrontendStmt::RefreshMatview(stmt)));
    }
    if let Some(stmt) = try_extract_comment_on(parse_result) {
        return Ok(Some(FrontendStmt::CommentOn(stmt)));
    }
    if let Some(stmt) = try_extract_grant(parse_result)? {
        return Ok(Some(FrontendStmt::Grant(stmt)));
    }
    if let Some(stmt) = try_extract_copy_from(parse_result)? {
        return Ok(Some(FrontendStmt::CopyFrom(stmt)));
    }
    if let Some(stmt) = crate::copy::try_extract_copy_to_stdout(sql, parse_result)? {
        return Ok(Some(FrontendStmt::CopyTo(stmt)));
    }
    Ok(None)
}

/// A CREATE FUNCTION statement for a function written in SQL.
#[derive(Debug, Clone)]
pub struct PgCreateFunctionStmt {
    /// The schema the statement names, None when it names none.
    pub schema: Option<String>,
    pub name: String,
    pub or_replace: bool,
    pub definition: FunctionDefinition,
    /// The statement's own text, which is what the frontend stores.
    pub sql: String,
}

/// What a CREATE FUNCTION statement defines, apart from the function's
/// name: a function in SQL, or a trigger function in PL/pgSQL.
#[derive(Debug, Clone)]
pub struct FunctionDefinition {
    pub parameters: Vec<SqlFunctionParameter>,
    /// The return type as written. PostgreSQL checks its modifiers, then ignores them.
    pub return_type: ast::Type,
    pub volatility: FunctionVolatility,
    /// The body as written, PostgreSQL's `pg_proc.prosrc`.
    pub source: String,
    /// What the body is, by the language of the function.
    pub body: FunctionBody,
    pub hints: FunctionPlannerHints,
}

/// What the body of a function is, by the language of the function.
#[derive(Debug, Clone)]
pub enum FunctionBody {
    /// The body of a function in SQL: the one expression that the body
    /// selects, as written. It has no cast to the return type: the typer
    /// checks it against the return type.
    Sql(ast::Expr),
    /// The body of a function in PL/pgSQL, as the tree that the PL/pgSQL
    /// compiler of PostgreSQL gives for the function. tursopg defines only
    /// trigger functions in PL/pgSQL, which PostgreSQL runs only as triggers.
    Plpgsql(Box<pg_query::protobuf::PLpgSqlFunction>),
}

/// What CREATE FUNCTION says about how the planner may treat a function.
/// tursopg inlines the function where it is called, so these only show in
/// `pg_proc`.
#[derive(Debug, Clone, PartialEq)]
pub struct FunctionPlannerHints {
    /// STRICT, which tursopg allows only for a function without parameters.
    pub strict: bool,
    pub leakproof: bool,
    /// The letter of `pg_proc.proparallel`: `s`afe, `r`estricted or `u`nsafe.
    pub parallel: char,
    pub cost: f64,
}

impl Default for FunctionPlannerHints {
    /// PostgreSQL's defaults for a function in the SQL language.
    fn default() -> Self {
        Self {
            strict: false,
            leakproof: false,
            parallel: 'u',
            cost: 100.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqlFunctionParameter {
    pub name: Option<String>,
    /// The type as written. PostgreSQL checks its modifiers, then ignores them.
    pub ty: ast::Type,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionVolatility {
    Immutable,
    Stable,
    Volatile,
}

impl FunctionVolatility {
    /// The letter of `pg_proc.provolatile`.
    pub fn letter(self) -> &'static str {
        match self {
            Self::Immutable => "i",
            Self::Stable => "s",
            Self::Volatile => "v",
        }
    }
}

/// The CREATE FUNCTION statement of `parse_result`, whose text is `sql`, or
/// None if the statement is another kind. Errors for a function that
/// tursopg cannot define: a function in the SQL language, whose body is one
/// SELECT of one expression without FROM, can be inlined where it is called,
/// and a trigger function in PL/pgSQL must compile. The frontend checks the
/// statements of the body of a trigger function.
fn try_extract_create_function(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<PgCreateFunctionStmt>, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::CreateFunctionStmt(create), ..)) = nodes.first() else {
        return Ok(None);
    };
    let plpgsql_function = crate::create_function::check_create_function(create, sql)?;
    let (schema, name) = match extract_key_columns(&create.funcname)?.as_slice() {
        [name] => (None, name.clone()),
        [schema, name] => (Some(schema.clone()), name.clone()),
        names => unreachable!("check_create_function rejects the function name {names:?}"),
    };
    // A call names a function of a schema by the schema and the function in
    // one name, so a dot in either would read as another schema and
    // function. Function names are looked up without regard to case. The
    // schema of a function is looked up by its name as written, where the
    // schema of a table is found without regard to case, so a schema name
    // with an uppercase letter would not be found.
    if name.contains(QUALIFIED_FUNCTION_NAME_SEPARATOR)
        || schema
            .as_deref()
            .is_some_and(|schema| schema.contains(QUALIFIED_FUNCTION_NAME_SEPARATOR))
    {
        return Err(ParseError::not_supported(
            "a dot in the function or schema name of CREATE FUNCTION",
        ));
    }
    if schema
        .iter()
        .chain([&name])
        .any(|name| name.bytes().any(|b| b.is_ascii_uppercase()))
    {
        return Err(ParseError::not_supported(
            "an uppercase letter in the function or schema name of CREATE FUNCTION",
        ));
    }
    let definition = function_definition(create, plpgsql_function)?;
    Ok(Some(PgCreateFunctionStmt {
        schema,
        name,
        or_replace: create.replace,
        definition,
        sql: sql.trim().trim_end_matches(';').trim_end().to_string(),
    }))
}

/// What `create` defines. `plpgsql_function` is the tree of the PL/pgSQL
/// compiler for a function in PL/pgSQL. Gives an internal error for a part
/// of the statement that it cannot read. For the statement of a user,
/// [`crate::create_function::check_create_function`] reports such a part
/// first, with the error of PostgreSQL.
fn function_definition(
    create: &pg_query::protobuf::CreateFunctionStmt,
    plpgsql_function: Option<pg_query::protobuf::PLpgSqlFunction>,
) -> Result<FunctionDefinition, ParseError> {
    use pg_query::protobuf::node::Node;

    let parameters = create
        .parameters
        .iter()
        .map(|parameter| match &parameter.node {
            Some(Node::FunctionParameter(parameter)) => sql_function_parameter(parameter),
            _ => Err(ParseError::internal_error("expected a function parameter")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let return_type = create
        .return_type
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("a function without RETURNS"))?;
    let translator = PostgreSQLTranslator::new();
    let return_type = translator.translate_type_name(return_type)?;
    let mut source = None;
    let mut is_plpgsql = false;
    let mut volatility = FunctionVolatility::Volatile;
    let mut hints = FunctionPlannerHints::default();
    for option in &create.options {
        let Some(Node::DefElem(option)) = &option.node else {
            continue;
        };
        match option.defname.as_str() {
            "as" => source = Some(function_source(option)?),
            "language" => is_plpgsql = def_elem_string_val(option).as_deref() == Some("plpgsql"),
            "volatility" => {
                volatility = match def_elem_string_val(option).as_deref() {
                    Some("immutable") => FunctionVolatility::Immutable,
                    Some("stable") => FunctionVolatility::Stable,
                    _ => FunctionVolatility::Volatile,
                }
            }
            "strict" => hints.strict = extract_def_elem_bool(option),
            "leakproof" => hints.leakproof = extract_def_elem_bool(option),
            "parallel" => {
                hints.parallel = match def_elem_string_val(option).as_deref() {
                    Some("safe") => 's',
                    Some("restricted") => 'r',
                    _ => 'u',
                }
            }
            "cost" => {
                hints.cost = match option.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
                    Some(Node::Integer(integer)) => f64::from(integer.ival),
                    Some(Node::Float(float)) => float.fval.parse().map_err(|_| {
                        ParseError::sqlstate(
                            ERRCODE_FEATURE_NOT_SUPPORTED,
                            format!("invalid number: {}", float.fval),
                        )
                    })?,
                    _ => return Err(ParseError::internal_error("COST requires a number")),
                }
            }
            _ => {}
        }
    }
    let source = source.ok_or_else(|| ParseError::internal_error("a function without a body"))?;
    let body = if is_plpgsql {
        let function = plpgsql_function.ok_or_else(|| {
            ParseError::internal_error("a PL/pgSQL function that did not compile")
        })?;
        FunctionBody::Plpgsql(Box::new(function))
    } else {
        FunctionBody::Sql(translator.translate_function_body(&source)?)
    };
    Ok(FunctionDefinition {
        parameters,
        return_type,
        volatility,
        source,
        body,
        hints,
    })
}

fn sql_function_parameter(
    parameter: &pg_query::protobuf::FunctionParameter,
) -> Result<SqlFunctionParameter, ParseError> {
    let type_name = parameter
        .arg_type
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("function parameter has no type"))?;
    Ok(SqlFunctionParameter {
        name: (!parameter.name.is_empty()).then(|| parameter.name.clone()),
        ty: PostgreSQLTranslator::new().translate_type_name(type_name)?,
    })
}

/// The body in the AS clause of CREATE FUNCTION.
fn function_source(option: &pg_query::protobuf::DefElem) -> Result<String, ParseError> {
    use pg_query::protobuf::node::Node;

    let Some(Node::List(list)) = option.arg.as_ref().and_then(|arg| arg.node.as_ref()) else {
        return Err(ParseError::internal_error("function body is not text"));
    };
    match list.items.as_slice() {
        [pg_query::protobuf::Node {
            node: Some(Node::String(source)),
        }] => Ok(source.sval.clone()),
        _ => Err(ParseError::not_supported("a function in an object file")),
    }
}

/// A DROP FUNCTION statement.
#[derive(Debug, Clone)]
pub struct PgDropFunctionStmt {
    pub functions: Vec<PgFunctionTarget>,
    pub if_exists: bool,
    pub cascade: bool,
    /// The statement's own text.
    pub sql: String,
}

/// A function that DROP FUNCTION or COMMENT ON FUNCTION names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgFunctionTarget {
    /// The schema the statement names, None when it names none.
    pub schema: Option<String>,
    pub name: String,
    /// The types of the arguments the statement lists, as it names them,
    /// None when it has no list, as in `DROP FUNCTION f`.
    pub argument_types: Option<Vec<ast::Type>>,
}

/// Extracts a DROP FUNCTION statement.
fn try_extract_drop_function(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<PgDropFunctionStmt>, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::ObjectType;

    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::DropStmt(drop), ..)) = nodes.first() else {
        return Ok(None);
    };
    if ObjectType::try_from(drop.remove_type) != Ok(ObjectType::ObjectFunction) {
        return Ok(None);
    }
    let functions = drop
        .objects
        .iter()
        .map(|object| {
            let Some(Node::ObjectWithArgs(function)) = &object.node else {
                return Err(ParseError::internal_error("expected a function name"));
            };
            function_target(function)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(PgDropFunctionStmt {
        functions,
        if_exists: drop.missing_ok,
        cascade: drop.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32,
        sql: sql.trim().trim_end_matches(';').trim_end().to_string(),
    }))
}

/// The function that `function` names in DROP FUNCTION or COMMENT ON
/// FUNCTION.
fn function_target(
    function: &pg_query::protobuf::ObjectWithArgs,
) -> Result<PgFunctionTarget, ParseError> {
    use pg_query::protobuf::node::Node;

    let (schema, name) = match extract_key_columns(&function.objname)?.as_slice() {
        [name] => (None, name.clone()),
        [schema, name] => (Some(schema.clone()), name.clone()),
        _ => return Err(ParseError::not_supported("a function name with a database")),
    };
    let argument_types = if function.args_unspecified {
        None
    } else {
        Some(
            function
                .objargs
                .iter()
                .map(|argument| match &argument.node {
                    Some(Node::TypeName(type_name)) => {
                        PostgreSQLTranslator::new().translate_type_name(type_name)
                    }
                    _ => Err(ParseError::internal_error("expected a type name")),
                })
                .collect::<Result<Vec<_>, _>>()?,
        )
    };
    Ok(PgFunctionTarget {
        schema,
        name,
        argument_types,
    })
}

fn copy_string_option(def: &pg_query::protobuf::DefElem) -> Result<String, ParseError> {
    def_elem_string_val(def).ok_or_else(|| {
        ParseError::sqlstate(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "COPY {} requires a string argument",
                def.defname.to_uppercase()
            ),
        )
    })
}

/// Parse a SQL referential action string to an AST RefAct.
fn parse_ref_act(action: &str) -> Option<ast::RefAct> {
    match action.to_uppercase().as_str() {
        "CASCADE" => Some(ast::RefAct::Cascade),
        "SET NULL" => Some(ast::RefAct::SetNull),
        "SET DEFAULT" => Some(ast::RefAct::SetDefault),
        "RESTRICT" => Some(ast::RefAct::Restrict),
        "NO ACTION" => Some(ast::RefAct::NoAction),
        _ => None,
    }
}

/// Deparse a PG expression node into a SQL string.
/// Handles literals, column refs, comparisons, boolean ops, and function calls.
fn deparse_default_expr(node: &pg_query::protobuf::Node) -> Option<String> {
    use pg_query::protobuf::node::Node;

    match &node.node {
        Some(Node::Integer(i)) => Some(i.ival.to_string()),
        Some(Node::Float(f)) => Some(f.fval.clone()),
        Some(Node::String(s)) => Some(format!("'{}'", s.sval.replace('\'', "''"))),
        Some(Node::AConst(a_const)) => {
            if let Some(ref val) = a_const.val {
                use pg_query::protobuf::a_const::Val;
                match val {
                    Val::Ival(i) => Some(i.ival.to_string()),
                    Val::Fval(f) => Some(f.fval.clone()),
                    Val::Sval(s) => Some(format!("'{}'", s.sval.replace('\'', "''"))),
                    Val::Bsval(s) => Some(format!("'{}'", s.bsval.clone())),
                    Val::Boolval(b) => Some(if b.boolval { "1" } else { "0" }.to_string()),
                }
            } else if a_const.isnull {
                Some("NULL".to_string())
            } else {
                None
            }
        }
        Some(Node::ColumnRef(col_ref)) => {
            let parts: Vec<String> = col_ref
                .fields
                .iter()
                .filter_map(|f| match &f.node {
                    Some(Node::String(s)) => Some(s.sval.clone()),
                    _ => None,
                })
                .collect();
            Some(parts.join("."))
        }
        Some(Node::AExpr(a_expr)) => {
            let op = a_expr.name.iter().rev().find_map(|n| match &n.node {
                Some(Node::String(s)) => Some(s.sval.clone()),
                _ => None,
            })?;
            let left = a_expr.lexpr.as_deref().and_then(deparse_default_expr)?;
            let right = a_expr.rexpr.as_deref().and_then(deparse_default_expr)?;
            Some(format!("{left} {op} {right}"))
        }
        Some(Node::BoolExpr(bool_expr)) => {
            use pg_query::protobuf::BoolExprType;
            let parts: Vec<String> = bool_expr
                .args
                .iter()
                .filter_map(deparse_default_expr)
                .collect();
            match bool_expr.boolop() {
                BoolExprType::AndExpr => Some(parts.join(" AND ")),
                BoolExprType::OrExpr => Some(parts.join(" OR ")),
                BoolExprType::NotExpr => parts.first().map(|p| format!("NOT {p}")),
                _ => None,
            }
        }
        Some(Node::FuncCall(func_call)) => {
            let name: Vec<String> = func_call
                .funcname
                .iter()
                .filter_map(|n| match &n.node {
                    Some(Node::String(s)) => Some(s.sval.clone()),
                    _ => None,
                })
                .collect();
            let func_name = name.join(".");
            // Strip pg_catalog schema prefix — functions are registered
            // without it.
            let func_name = func_name.strip_prefix("pg_catalog.").unwrap_or(&func_name);
            let args: Vec<String> = func_call
                .args
                .iter()
                .filter_map(deparse_default_expr)
                .collect();
            Some(format!("{func_name}({args})", args = args.join(", ")))
        }
        Some(Node::SqlvalueFunction(svf)) => {
            use pg_query::protobuf::SqlValueFunctionOp;
            match SqlValueFunctionOp::try_from(svf.op) {
                Ok(
                    SqlValueFunctionOp::SvfopCurrentTimestamp
                    | SqlValueFunctionOp::SvfopLocaltimestamp,
                ) => Some("strftime('%Y-%m-%d %H:%M:%f', 'now')".to_string()),
                Ok(SqlValueFunctionOp::SvfopCurrentDate) => Some("CURRENT_DATE".to_string()),
                Ok(
                    SqlValueFunctionOp::SvfopCurrentTime
                    | SqlValueFunctionOp::SvfopCurrentTimeN
                    | SqlValueFunctionOp::SvfopLocaltime
                    | SqlValueFunctionOp::SvfopLocaltimeN,
                ) => Some("CURRENT_TIME".to_string()),
                _ => None,
            }
        }
        Some(Node::TypeCast(type_cast)) => {
            // Handle DEFAULT expressions with type casts like '0'::integer
            type_cast.arg.as_deref().and_then(deparse_default_expr)
        }
        _ => None,
    }
}

fn function_call(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    ast::Expr::FunctionCall {
        name: exact_name(name),
        distinctness: None,
        args: args.into_iter().map(Box::new).collect(),
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

fn exact_name(name: impl Into<String>) -> ast::Name {
    ast::Name::exact(name.into())
}

/// Converts a CamelCase identifier to UPPER CASE SQL keywords.
/// e.g. "CreateExtension" → "CREATE EXTENSION", "AlterRole" → "ALTER ROLE"
fn camel_to_sql(s: &str) -> String {
    let mut result = String::with_capacity(s.len() + 4);
    for ch in s.chars() {
        if ch.is_uppercase() && !result.is_empty() {
            result.push(' ');
        }
        result.push(ch.to_ascii_uppercase());
    }
    result
}

/// The workaround for a statement that tursopg refuses, if one keeps the
/// results of queries the same.
fn unsupported_statement_hint(node: &NodeRef) -> Option<&'static str> {
    match node {
        NodeRef::VacuumStmt(_)
        | NodeRef::CheckPointStmt(_)
        | NodeRef::ReindexStmt(_)
        | NodeRef::ClusterStmt(_) => {
            Some("Remove this statement; it does not change the results of queries.")
        }
        NodeRef::PrepareStmt(_) | NodeRef::ExecuteStmt(_) | NodeRef::DeallocateStmt(_) => Some(
            "Use the prepared statements of your driver (the extended query protocol) instead.",
        ),
        _ => None,
    }
}

/// The error for a FROM item that is not a table, join, subquery or function.
fn unsupported_from_item(node: Option<&pg_query::protobuf::node::Node>) -> ParseError {
    match node {
        // FIXME(pg-xml): tursopg has no type xml and no XMLTABLE.
        Some(pg_query::protobuf::node::Node::RangeTableFunc(_)) => {
            ParseError::not_supported("XMLTABLE")
        }
        // FIXME(pg-json-table): tursopg has no table function of a JSON path.
        Some(pg_query::protobuf::node::Node::JsonTable(_)) => {
            ParseError::not_supported("JSON_TABLE")
        }
        // FIXME(pg-tablesample): core cannot scan a sample of a table's pages.
        Some(pg_query::protobuf::node::Node::RangeTableSample(_)) => {
            ParseError::not_supported("TABLESAMPLE")
        }
        other => unreachable!("the grammar gives no FROM item {}", parse_node_name(other)),
    }
}

/// The kind name of a parse node, such as `GroupingSet`, for an error message.
fn parse_node_name(node: Option<&pg_query::protobuf::node::Node>) -> String {
    let Some(node) = node else {
        return "(none)".to_string();
    };
    let debug = format!("{node:?}");
    debug.split('(').next().unwrap_or("unknown").to_string()
}

/// Returns a human-readable SQL name for a `NodeRef` statement type.
/// Strips the "Stmt" suffix and converts CamelCase → "CREATE EXTENSION" etc.
fn node_ref_name(node: &NodeRef) -> String {
    if let NodeRef::CreateTrigStmt(_) = node {
        return "CREATE TRIGGER".to_string();
    }
    let debug = format!("{node:?}");
    let variant = debug.split('(').next().unwrap_or("unknown");
    camel_to_sql(variant.trim_end_matches("Stmt"))
}

/// Returns a human-readable name for an `AlterTableType` variant.
/// Strips the "At" prefix and converts CamelCase → SQL words.
fn alter_subtype_name(subtype: pg_query::protobuf::AlterTableType) -> String {
    let debug = format!("{subtype:?}");
    let trimmed = debug.strip_prefix("At").unwrap_or(&debug);
    camel_to_sql(trimmed)
}

/// Returns a human-readable name for a `DROP` object type.
/// Strips the "Object" prefix and uppercases.
fn drop_object_type_name(obj_type: pg_query::protobuf::ObjectType) -> String {
    let debug = format!("{obj_type:?}");
    debug
        .strip_prefix("Object")
        .unwrap_or(&debug)
        .to_ascii_uppercase()
}

/// How a rename of `object_type` is written, such as `ALTER ROLE ... RENAME`.
fn renamed_object_name(object_type: pg_query::protobuf::ObjectType) -> String {
    use pg_query::protobuf::ObjectType;
    match object_type {
        ObjectType::ObjectTabconstraint => "ALTER TABLE ... RENAME CONSTRAINT".to_string(),
        ObjectType::ObjectMatview => "ALTER MATERIALIZED VIEW ... RENAME".to_string(),
        other => format!("ALTER {} ... RENAME", drop_object_type_name(other)),
    }
}

fn reject_constraint_attributes(
    constraint: &pg_query::protobuf::Constraint,
) -> Result<(), ParseError> {
    use pg_query::protobuf::ConstrType;

    let contype = ConstrType::try_from(constraint.contype).unwrap_or(ConstrType::Undefined);
    // FIXME(pg-ri-triggers): PostgreSQL checks a DEFERRABLE key at COMMIT, names the key
    // that fails and rolls back. Core counts deferred violations without the key, and a
    // failed COMMIT keeps the transaction open. A queue of key checks run at COMMIT replaces this.
    if constraint.deferrable
        || constraint.initdeferred
        || matches!(
            contype,
            ConstrType::ConstrAttrDeferrable | ConstrType::ConstrAttrDeferred
        )
    {
        return Err(ParseError::not_supported(
            "a DEFERRABLE / INITIALLY DEFERRED constraint",
        ));
    }
    if constraint
        .pktable
        .as_ref()
        .is_some_and(|pktable| !pktable.catalogname.is_empty())
    {
        return Err(ParseError::not_supported(
            "foreign key referencing a table in another database",
        ));
    }
    if !constraint.including.is_empty() {
        return Err(ParseError::not_supported("INCLUDE on a constraint")
            .with_hint("Remove the INCLUDE clause."));
    }
    if (!constraint.options.is_empty() && contype != ConstrType::ConstrIdentity)
        || !constraint.indexspace.is_empty()
    {
        return Err(ParseError::not_supported(
            "WITH (storage parameters) / USING INDEX TABLESPACE on a constraint",
        ));
    }
    if !constraint.indexname.is_empty() {
        return Err(ParseError::not_supported("constraint USING INDEX"));
    }
    if constraint.nulls_not_distinct {
        return Err(ParseError::not_supported("NULLS NOT DISTINCT"));
    }
    if !constraint.fk_del_set_cols.is_empty() {
        return Err(ParseError::not_supported(
            "ON DELETE SET NULL / SET DEFAULT with a column list",
        ));
    }
    // FIXME(pg-ri-triggers): MATCH FULL refuses a key with some NULL and some non-NULL
    // columns (RI_FKey_check, RI_Initial_Check). A core foreign key has no match type and
    // skips a key with any NULL column. A match type in the key and its checks replaces this.
    if !matches!(constraint.fk_matchtype.as_str(), "" | "s") {
        let error = ParseError::not_supported("a MATCH FULL / MATCH PARTIAL foreign key");
        return Err(if constraint.fk_matchtype == "f" {
            error.with_hint("Use MATCH SIMPLE and add a CHECK that the referencing columns are all NULL or all non-NULL, such as CHECK ((a IS NULL) = (b IS NULL)).")
        } else {
            error
        });
    }
    if constraint.is_no_inherit {
        return Err(
            ParseError::not_supported("a NO INHERIT constraint").with_hint("Remove NO INHERIT.")
        );
    }
    // FIXME(pg-constraint): pg_constraint.conenforced and convalidated. A NOT ENFORCED
    // constraint is never checked, and a NOT VALID one skips the existing rows until
    // VALIDATE CONSTRAINT. The schema has no such state; stored state that the checks read
    // replaces these refusals.
    if !constraint.is_enforced
        && matches!(contype, ConstrType::ConstrCheck | ConstrType::ConstrForeign)
    {
        return Err(ParseError::not_supported("a NOT ENFORCED constraint"));
    }
    if constraint.skip_validation {
        return Err(ParseError::not_supported("a NOT VALID constraint"));
    }
    if constraint.without_overlaps {
        return Err(ParseError::not_supported("WITHOUT OVERLAPS"));
    }
    if constraint.pk_with_period || constraint.fk_with_period {
        return Err(ParseError::not_supported("PERIOD in a key"));
    }
    Ok(())
}

/// Sets `name` to the name of `constraint`, a NOT NULL constraint of a
/// column, when it has one. `name` is the name that an earlier NOT NULL of
/// the column has. As in PostgreSQL, a column cannot have two NOT NULL
/// constraints with different names.
fn record_not_null_name<'a>(
    name: &mut Option<&'a str>,
    constraint: &'a pg_query::protobuf::Constraint,
) -> Result<(), ParseError> {
    if constraint.conname.is_empty() {
        return Ok(());
    }
    if let Some(earlier) = name.filter(|earlier| *earlier != constraint.conname) {
        return Err(ParseError::internal_error(format!(
            "conflicting not-null constraint names \"{earlier}\" and \"{}\"",
            constraint.conname
        )));
    }
    *name = Some(&constraint.conname);
    Ok(())
}

fn constr_type_name(contype: pg_query::protobuf::ConstrType) -> String {
    use pg_query::protobuf::ConstrType;
    match contype {
        ConstrType::ConstrIdentity => "GENERATED ... AS IDENTITY".into(),
        ConstrType::ConstrGenerated => "GENERATED ALWAYS AS (...) STORED".into(),
        ConstrType::ConstrExclusion => "EXCLUDE".into(),
        ConstrType::ConstrCheck => "CHECK".into(),
        ConstrType::ConstrForeign => "REFERENCES".into(),
        ConstrType::ConstrPrimary => "PRIMARY KEY".into(),
        ConstrType::ConstrNotnull => "NOT NULL".into(),
        other => {
            let debug = format!("{other:?}");
            debug
                .strip_prefix("Constr")
                .unwrap_or(&debug)
                .to_ascii_uppercase()
        }
    }
}

/// Refuses a temporary relation (with `what` in the message) and an unlogged one.
fn reject_temporary(relation: &pg_query::protobuf::RangeVar, what: &str) -> Result<(), ParseError> {
    if relation.relpersistence == "t" {
        return Err(ParseError::not_supported(what));
    }
    // FIXME(pg-unlogged): Turso writes every relation to the WAL, so an unlogged relation
    // would be permanent with a wrong pg_class row. Unlogged storage replaces this refusal.
    if relation.relpersistence == "u" {
        return Err(ParseError::not_supported("an UNLOGGED relation"));
    }
    Ok(())
}

fn reject_table_storage_clauses(
    options: &[pg_query::protobuf::Node],
    tablespace: &str,
    access_method: &str,
) -> Result<(), ParseError> {
    if !options.is_empty() {
        return Err(ParseError::not_supported("WITH (storage parameters)")
            .with_hint("Remove the WITH clause."));
    }
    if !tablespace.is_empty() {
        return Err(
            ParseError::not_supported("TABLESPACE").with_hint("Remove the TABLESPACE clause.")
        );
    }
    if !access_method.is_empty() && !access_method.eq_ignore_ascii_case("heap") {
        return Err(
            ParseError::not_supported(format!("table access method {access_method}"))
                .with_hint("Remove the USING clause."),
        );
    }
    Ok(())
}

/// The COLLATE name of a column definition, as written.
fn column_collation(
    col_def: &pg_query::protobuf::ColumnDef,
) -> Result<Option<ast::NamedColumnConstraint>, ParseError> {
    let Some(collate) = &col_def.coll_clause else {
        return Ok(None);
    };
    Ok(Some(ast::NamedColumnConstraint {
        name: None,
        constraint: ast::ColumnConstraint::Collate {
            collation_name: collation_name(&collate.collname)?,
        },
    }))
}

/// Refuses a string constant as an index key, as PostgreSQL does. SQLite would read it as
/// a column name.
fn reject_string_constant_index_key(key: &pg_query::protobuf::Node) -> Result<(), ParseError> {
    use pg_query::protobuf::{a_const::Val, node::Node, AConst};
    // FIXME(pg-catalog): PostgreSQL finds no btree operator class for type unknown. A lookup
    // of the key type's operator class replaces this syntax check.
    if let Some(Node::AConst(AConst {
        val: Some(Val::Sval(_)),
        ..
    })) = &key.node
    {
        return Err(ParseError::sqlstate(
            ERRCODE_UNDEFINED_OBJECT,
            "data type unknown has no default operator class for access method \"btree\"",
        )
        .with_hint(
            "You must specify an operator class for the index or define a default operator \
             class for the data type.",
        ));
    }
    Ok(())
}

fn reject_index_elem_clauses(
    elem: &pg_query::protobuf::IndexElem,
    context: &str,
) -> Result<(), ParseError> {
    if !elem.opclass.is_empty() || !elem.opclassopts.is_empty() {
        return Err(
            ParseError::not_supported(format!("an operator class in {context}"))
                .with_hint("Remove the operator class."),
        );
    }
    Ok(())
}

fn reject_into_clause(
    into_clause: &pg_query::protobuf::IntoClause,
    relation: &pg_query::protobuf::RangeVar,
    label: &str,
) -> Result<(), ParseError> {
    reject_temporary(relation, &format!("{label} with a temporary table"))?;
    reject_table_storage_clauses(
        &into_clause.options,
        &into_clause.table_space_name,
        &into_clause.access_method,
    )?;
    if matches!(
        pg_query::protobuf::OnCommitAction::try_from(into_clause.on_commit),
        Ok(pg_query::protobuf::OnCommitAction::OncommitDeleteRows
            | pg_query::protobuf::OnCommitAction::OncommitDrop)
    ) {
        return Err(ParseError::not_supported("ON COMMIT DELETE ROWS / DROP"));
    }
    Ok(())
}

/// ORDER BY and GROUP BY read an integer constant as a position in the select
/// list, so with no columns PostgreSQL rejects every such position.
fn reject_positions_in_empty_select_list(
    select: &pg_query::protobuf::SelectStmt,
) -> Result<(), ParseError> {
    use pg_query::protobuf::{a_const, node::Node, AConst};

    let order_by = select
        .sort_clause
        .iter()
        .filter_map(|item| match &item.node {
            Some(Node::SortBy(sort_by)) => sort_by.node.as_deref(),
            _ => None,
        });
    let items = order_by
        .map(|item| ("ORDER BY", item))
        .chain(select.group_clause.iter().map(|item| ("GROUP BY", item)));
    for (clause, item) in items {
        if let Some(Node::AConst(AConst {
            val: Some(a_const::Val::Ival(position)),
            ..
        })) = &item.node
        {
            return Err(ParseError::sqlstate(
                ERRCODE_INVALID_COLUMN_REFERENCE,
                format!("{clause} position {} is not in select list", position.ival),
            ));
        }
    }
    Ok(())
}

fn is_set_operation(stmt: &pg_query::protobuf::SelectStmt) -> bool {
    use pg_query::protobuf::SetOperation;
    !matches!(stmt.op(), SetOperation::SetopNone | SetOperation::Undefined)
}

/// Whether `stmt` is a VALUES list and not a SELECT.
fn is_values(stmt: &pg_query::protobuf::SelectStmt) -> bool {
    !stmt.values_lists.is_empty() && stmt.target_list.is_empty()
}

fn has_own_select_clauses(stmt: &pg_query::protobuf::SelectStmt) -> bool {
    !stmt.sort_clause.is_empty()
        || stmt.limit_count.is_some()
        || stmt.limit_offset.is_some()
        || stmt.with_clause.is_some()
        || !stmt.locking_clause.is_empty()
}

fn compound_operator(
    stmt: &pg_query::protobuf::SelectStmt,
) -> Result<ast::CompoundOperator, ParseError> {
    use pg_query::protobuf::SetOperation;
    match (stmt.op(), stmt.all) {
        (SetOperation::SetopUnion, true) => Ok(ast::CompoundOperator::UnionAll),
        (SetOperation::SetopUnion, false) => Ok(ast::CompoundOperator::Union),
        (SetOperation::SetopIntersect, false) => Ok(ast::CompoundOperator::Intersect),
        (SetOperation::SetopExcept, false) => Ok(ast::CompoundOperator::Except),
        (SetOperation::SetopIntersect | SetOperation::SetopExcept, true) => {
            Err(ParseError::not_supported("INTERSECT ALL / EXCEPT ALL"))
        }
        (other, _) => unreachable!("a set operation of the grammar is not {other:?}"),
    }
}

fn reject_column_aliases(
    alias: &Option<pg_query::protobuf::Alias>,
    what: &str,
) -> Result<(), ParseError> {
    if alias.as_ref().is_some_and(|a| !a.colnames.is_empty()) {
        let error = ParseError::not_supported(format!("a column alias list on {what}"));
        return Err(if what == "a table" {
            error.with_hint(
                "Rename the columns with AS in a subquery: (SELECT a AS p, ... FROM t) AS x.",
            )
        } else {
            error
        });
    }
    Ok(())
}

/// The text of a String node, or None for any other node.
pub(crate) fn string_value(node: &pg_query::protobuf::Node) -> Option<&str> {
    match &node.node {
        Some(pg_query::protobuf::node::Node::String(string)) => Some(string.sval.as_str()),
        _ => None,
    }
}

/// A function call's name as written. A qualified call is named `schema.function`, and
/// [split_function_name] splits it again.
fn function_name(names: &[pg_query::protobuf::Node]) -> Result<String, ParseError> {
    let names = extract_key_columns(names)?;
    let (schema, name) = match names.as_slice() {
        [name] => (None, name),
        [schema, name] => (Some(schema), name),
        [] => return Err(ParseError::internal_error("missing function name")),
        [_, _, _] => return Err(ParseError::not_supported("a cross-database reference")),
        _ => {
            return Err(ParseError::syntax_error(format!(
                "improper qualified name (too many dotted names): {}",
                names.join(".")
            )))
        }
    };
    let has_separator = |part: &String| part.contains(QUALIFIED_FUNCTION_NAME_SEPARATOR);
    if has_separator(name) || schema.is_some_and(has_separator) {
        // FIXME(pg-search-path): a dot in a quoted name would read as a schema separator.
        // A schema field in `ast::Expr::FunctionCall` replaces this refusal.
        return Err(ParseError::not_supported(format!(
            "the function name {}, which has a dot in one part,",
            names.join(".")
        )));
    }
    Ok(match schema {
        Some(schema) => qualified_function_name(schema, name),
        None => name.clone(),
    })
}

const QUALIFIED_FUNCTION_NAME_SEPARATOR: char = '.';

/// The name that a call of function `name` of schema `schema` has in the
/// translated statement.
pub fn qualified_function_name(schema: &str, name: &str) -> String {
    format!("{schema}{QUALIFIED_FUNCTION_NAME_SEPARATOR}{name}")
}

/// The schema and the function that the function name `name` of a
/// translated statement stands for. The schema is None for a name that was
/// written without one.
pub fn split_function_name(name: &str) -> (Option<&str>, &str) {
    match name.split_once(QUALIFIED_FUNCTION_NAME_SEPARATOR) {
        Some((schema, name)) => (Some(schema), name),
        None => (None, name),
    }
}

/// An operator name as written: `+`, or the parts of `OPERATOR(pg_catalog.+)`.
fn operator_name(names: &[pg_query::protobuf::Node]) -> Result<ast::OperatorName, ParseError> {
    let names = extract_key_columns(names)?;
    match names.as_slice() {
        [name] => Ok(ast::OperatorName::unqualified(name.clone())),
        [schema, name] => Ok(ast::OperatorName {
            schema: Some(schema.clone()),
            name: name.clone(),
        }),
        [] => Err(ParseError::internal_error("missing operator name")),
        [_, _, _] => Err(ParseError::not_supported("a cross-database reference")),
        _ => Err(ParseError::syntax_error(format!(
            "improper qualified name (too many dotted names): {}",
            names.join(".")
        ))),
    }
}

/// The name of a collation as the statement writes it, without a schema.
fn collation_name(names: &[pg_query::protobuf::Node]) -> Result<ast::Name, ParseError> {
    let names = extract_key_columns(names)?;
    match names.as_slice() {
        [name] => Ok(exact_name(name.clone())),
        [schema, name] if is_pg_catalog(schema) => Ok(exact_name(name.clone())),
        [schema, name] => {
            // FIXME(pg-search-path): all collations are in pg_catalog, and `ast::Expr::Collate` has
            // no schema. A schema in the node and a lookup with it replace this refusal.
            Err(ParseError::not_supported(format!(
                "the collation name {schema}.{name}, which names a schema other than pg_catalog,"
            )))
        }
        [] => Err(ParseError::internal_error("missing collation name")),
        _ => Err(ParseError::not_supported("a cross-database reference")),
    }
}

/// Refuses `t.*` where PostgreSQL expands it to one value per column of `t`.
// FIXME(pg-row-expansion): the AST has no node that the binder expands into the columns.
fn refuse_star_to_expand(node: &pg_query::protobuf::Node, place: &str) -> Result<(), ParseError> {
    use pg_query::protobuf::node::Node;

    let ends_in_star = |nodes: &[pg_query::protobuf::Node]| matches!(nodes.last(), Some(last) if matches!(last.node, Some(Node::AStar(_))));
    let is_star = match &node.node {
        Some(Node::ColumnRef(column)) => ends_in_star(&column.fields),
        Some(Node::AIndirection(indirection)) => ends_in_star(&indirection.indirection),
        _ => false,
    };
    if is_star {
        return Err(ParseError::not_supported(format!(".* in {place}")));
    }
    Ok(())
}

/// Wraps `node` in `ast::Expr::Unresolved`, which the typer replaces with a typed node.
fn unresolved(node: ast::Unresolved) -> ast::Expr {
    ast::Expr::Unresolved(Box::new(node))
}

/// `base[..][..]`, or `base` when it has no subscripts.
fn subscripted(base: ast::Expr, indices: Vec<ast::SubscriptIndex>) -> ast::Expr {
    if indices.is_empty() {
        return base;
    }
    unresolved(ast::Unresolved::Subscript { base, indices })
}

/// Whether a call has VARIADIC, `*`, DISTINCT, ORDER BY, WITHIN GROUP, FILTER or OVER.
fn function_call_is_decorated(func_call: &pg_query::protobuf::FuncCall) -> bool {
    func_call.func_variadic
        || func_call.agg_star
        || func_call.agg_distinct
        || func_call.agg_filter.is_some()
        || !func_call.agg_order.is_empty()
        || func_call.agg_within_group
        || func_call.over.is_some()
}

/// The one expression of `source`, a SELECT with one expression and no other clause.
fn selected_value(source: &str) -> Result<pg_query::protobuf::Node, ParseError> {
    let parse_result = crate::parse(source)?;
    one_selected_value(&parse_result).cloned().ok_or_else(|| {
        ParseError::not_supported("a function body that is not one SELECT of one expression")
    })
}

/// The expression of `parse_result` when it is one SELECT of one expression,
/// other than `*`, without another clause.
pub(crate) fn one_selected_value(parse_result: &ParseResult) -> Option<&pg_query::protobuf::Node> {
    use pg_query::protobuf::node::Node;

    let [statement] = parse_result.protobuf.stmts.as_slice() else {
        return None;
    };
    let Some(Node::SelectStmt(select)) = statement.stmt.as_ref().and_then(|s| s.node.as_ref())
    else {
        return None;
    };
    if !crate::policy_condition::is_one_value(select) {
        return None;
    }
    let [target] = select.target_list.as_slice() else {
        unreachable!("is_one_value checks that the SELECT has one target");
    };
    if is_bare_star(target) {
        return None;
    }
    let Some(Node::ResTarget(target)) = &target.node else {
        return None;
    };
    target.val.as_deref()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontend_stmt_names_each_kind_the_frontend_runs() {
        let kind = |sql: &str| {
            let parsed = crate::parse(sql).unwrap();
            frontend_stmt(sql, &parsed).unwrap().map(|stmt| match stmt {
                FrontendStmt::Set(_) => "set",
                FrontendStmt::SetTransaction => "set transaction",
                FrontendStmt::Show(_) => "show",
                FrontendStmt::ResetAll => "reset all",
                FrontendStmt::DiscardAll => "discard all",
                FrontendStmt::CreateSchema(_) => "create schema",
                FrontendStmt::DropSchema(_) => "drop schema",
                FrontendStmt::DropRelations(_) => "drop relations",
                FrontendStmt::CreateFunction(_) => "create function",
                FrontendStmt::DropFunction(_) => "drop function",
                FrontendStmt::CreateTrigger(_) => "create trigger",
                FrontendStmt::DropTrigger(_) => "drop trigger",
                FrontendStmt::Truncate(_) => "truncate",
                FrontendStmt::RefreshMatview(_) => "refresh matview",
                FrontendStmt::CommentOn(_) => "comment on",
                FrontendStmt::Grant(_) => "grant",
                FrontendStmt::CopyFrom(_) => "copy from",
                FrontendStmt::CopyTo(_) => "copy to",
                FrontendStmt::Prepare(_) => "prepare",
                FrontendStmt::Deallocate(_) => "deallocate",
                FrontendStmt::TypeCatalog(_) => "type catalog",
                FrontendStmt::ExtensionCatalog(_) => "extension catalog",
            })
        };
        for (sql, want) in [
            ("CREATE TYPE mood AS ENUM ('ok')", "type catalog"),
            ("DROP TYPE mood", "type catalog"),
            ("DROP DOMAIN other.d", "type catalog"),
            ("CREATE EXTENSION pgcrypto", "extension catalog"),
            ("DROP EXTENSION pgcrypto", "extension catalog"),
            ("SET search_path TO app", "set"),
            ("RESET search_path", "set"),
            (
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                "set transaction",
            ),
            ("SHOW search_path", "show"),
            ("RESET ALL", "reset all"),
            ("DISCARD ALL", "discard all"),
            ("CREATE SCHEMA IF NOT EXISTS app", "create schema"),
            ("DROP SCHEMA app CASCADE", "drop schema"),
            (
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "create function",
            ),
            ("DROP FUNCTION IF EXISTS app.f(int)", "drop function"),
            (
                "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE PROCEDURE f('a')",
                "create trigger",
            ),
            ("DROP TRIGGER IF EXISTS tr ON app.t CASCADE", "drop trigger"),
            ("TRUNCATE a, b", "truncate"),
            ("REFRESH MATERIALIZED VIEW mv", "refresh matview"),
            ("COMMENT ON TABLE t IS 'x'", "comment on"),
            ("GRANT SELECT ON t TO alice", "grant"),
            ("REVOKE SELECT ON t FROM alice", "grant"),
            ("COPY t FROM '/tmp/t.csv'", "copy from"),
            ("COPY t TO STDOUT", "copy to"),
        ] {
            assert_eq!(kind(sql), Some(want), "{sql}");
        }
        for sql in ["SELECT 1", "CREATE TABLE t (id int)", "DROP TABLE t"] {
            assert_eq!(kind(sql), None, "{sql}");
        }
    }

    #[test]
    fn create_sequence_as_type_bounds_the_range() {
        let bounds = |sql: &str| {
            let stmt = PostgreSQLTranslator::new()
                .translate(&crate::parse(sql).unwrap())
                .unwrap();
            let ast::Stmt::CreateSequence {
                min_value,
                max_value,
                ..
            } = stmt
            else {
                panic!("expected CREATE SEQUENCE, got {stmt:?}");
            };
            (min_value, max_value)
        };
        assert_eq!(
            bounds("CREATE SEQUENCE s AS integer START WITH 1"),
            (None, Some(i32::MAX as i64))
        );
        assert_eq!(
            bounds("CREATE SEQUENCE s AS smallint INCREMENT BY -1"),
            (Some(i16::MIN as i64), None)
        );
        assert_eq!(
            bounds("CREATE SEQUENCE s AS integer MAXVALUE 10"),
            (None, Some(10))
        );
        assert_eq!(
            bounds("CREATE SEQUENCE s AS bigint"),
            (None, Some(i64::MAX))
        );
        let err = PostgreSQLTranslator::new()
            .translate(&crate::parse("CREATE SEQUENCE s AS smallint MAXVALUE 100000").unwrap())
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "MAXVALUE (100000) is out of range for sequence data type smallint"
        );
        let err = PostgreSQLTranslator::new()
            .translate(&crate::parse("CREATE SEQUENCE s AS numeric").unwrap())
            .unwrap_err()
            .to_string();
        assert_eq!(err, "sequence type must be smallint, integer, or bigint");
    }

    #[test]
    fn from_column_alias_lists_rename_columns() {
        let translate = |sql: &str| {
            PostgreSQLTranslator::new()
                .translate(&crate::parse(sql).unwrap())
                .map(|stmt| stmt.to_string())
        };
        for (sql, expected) in [
            (
                "SELECT * FROM (SELECT 1, 2) AS s(p, q)",
                "SELECT * FROM (WITH s (p, q) AS (SELECT 1, 2) SELECT * FROM s) s",
            ),
            (
                "SELECT * FROM (VALUES (1, 2)) AS v(a)",
                "SELECT * FROM (WITH v (a, column2) AS (VALUES (1, 2)) SELECT * FROM v) v",
            ),
            (
                "SELECT * FROM (SELECT * FROM v) AS v(a)",
                "SELECT * FROM (WITH __column_alias_list_0 (a) AS (SELECT * FROM v) SELECT * FROM __column_alias_list_0) v",
            ),
        ] {
            assert_eq!(translate(sql).unwrap(), expected, "{sql}");
        }
        assert_eq!(
            translate("SELECT * FROM (SELECT 1) AS s(a, b)")
                .unwrap_err()
                .to_string(),
            "table \"s\" has 1 columns available but 2 columns specified"
        );
    }

    #[test]
    fn create_index_keeps_table_schema() {
        let parsed = crate::parse("CREATE INDEX i ON s.t (a)").unwrap();
        let stmt = PostgreSQLTranslator::new().translate(&parsed).unwrap();
        let ast::Stmt::CreateIndex { idx_name, .. } = stmt else {
            panic!("expected CREATE INDEX, got {stmt:?}");
        };
        assert_eq!(idx_name.namespace.as_ref().map(|n| n.as_str()), Some("s"));
        assert_eq!(idx_name.name.as_str(), "i");
    }

    #[test]
    fn test_varchar_column_type() {
        let translator = PostgreSQLTranslator::new();
        let sql = "CREATE TABLE t(f1 varchar(4))";
        let parse_result = crate::parse(sql).unwrap();
        let stmt = translator.translate(&parse_result).unwrap();
        if let ast::Stmt::CreateTable { body, .. } = &stmt {
            if let ast::CreateTableBody::ColumnsAndConstraints { columns, .. } = body {
                let col = &columns[0];
                let col_type = col.col_type.as_ref().unwrap();
                assert_eq!(col_type.name, "varchar");
                assert!(
                    matches!(col_type.size, Some(ast::TypeSize::MaxSize(_))),
                    "expected MaxSize, got {:?}",
                    col_type.size
                );
            } else {
                panic!("expected ColumnsAndConstraints");
            }
        } else {
            panic!("expected CreateTable, got {stmt:?}");
        }
    }

    #[test]
    fn test_numeric_column_type() {
        let translator = PostgreSQLTranslator::new();
        let sql = "CREATE TABLE t(f1 numeric(10, 2))";
        let parse_result = crate::parse(sql).unwrap();
        let stmt = translator.translate(&parse_result).unwrap();
        if let ast::Stmt::CreateTable { body, .. } = &stmt {
            if let ast::CreateTableBody::ColumnsAndConstraints { columns, .. } = body {
                let col = &columns[0];
                let col_type = col.col_type.as_ref().unwrap();
                assert_eq!(col_type.name, "numeric");
                assert!(
                    matches!(col_type.size, Some(ast::TypeSize::TypeSize(_, _))),
                    "expected TypeSize, got {:?}",
                    col_type.size
                );
            } else {
                panic!("expected ColumnsAndConstraints");
            }
        } else {
            panic!("expected CreateTable, got {stmt:?}");
        }
    }

    #[test]
    fn test_unary_plus() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT +42";
        let parse_result = crate::parse(sql).unwrap();
        let stmt = translator.translate(&parse_result).unwrap();
        assert!(matches!(stmt, ast::Stmt::Select(_)));
    }

    #[test]
    fn test_unary_minus() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT -42";
        let parse_result = crate::parse(sql).unwrap();
        let stmt = translator.translate(&parse_result).unwrap();
        assert!(matches!(stmt, ast::Stmt::Select(_)));
    }

    #[test]
    fn test_basic_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE id = 1";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);

        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            // Check the select body
            if let ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                ..
            } = &select.body.select
            {
                // Should have one result column (*)
                assert_eq!(columns.len(), 1);
                matches!(columns[0], ast::ResultColumn::Star);

                // Should have FROM clause
                assert!(from.is_some());

                // Should have WHERE clause
                assert!(where_clause.is_some());
            } else {
                panic!("Expected OneSelect::Select");
            }
        }
    }

    #[test]
    fn test_table_name_mapping() {
        let translator = PostgreSQLTranslator::new();

        // Test pg_tables passes through as a virtual table (not mapped to sqlite_master)
        let sql = "SELECT * FROM pg_tables";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { from, .. } = &select.body.select {
                if let Some(from_clause) = from {
                    if let ast::SelectTable::Table(qualified_name, _, _) = &*from_clause.select {
                        assert_eq!(qualified_name.name.as_str(), "pg_tables");
                    } else {
                        panic!("Expected table reference");
                    }
                } else {
                    panic!("Expected FROM clause");
                }
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected select query");
        }
    }

    #[test]
    fn test_simple_select_star() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM sqlite_master";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { columns, from, .. } = &select.body.select {
                // Should have one result column: *
                assert_eq!(columns.len(), 1);
                assert!(
                    matches!(columns[0], ast::ResultColumn::Star),
                    "Expected ResultColumn::Star but got {:?}",
                    columns[0]
                );

                // Should have FROM clause
                if let Some(from_clause) = from {
                    if let ast::SelectTable::Table(qualified_name, alias, _) = &*from_clause.select
                    {
                        assert_eq!(qualified_name.name.as_str(), "sqlite_master");
                        assert!(alias.is_none());
                    } else {
                        panic!("Expected table reference");
                    }
                } else {
                    panic!("Expected FROM clause");
                }
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected select query");
        }
    }

    #[test]
    fn test_column_expressions() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT id, name FROM users";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { columns, from, .. } = &select.body.select {
                // Should have two result columns: id, name
                assert_eq!(columns.len(), 2);

                // First column should be 'id'
                if let ast::ResultColumn::Expr(expr, alias) = &columns[0] {
                    assert!(
                        matches!(**expr, ast::Expr::Id(_)),
                        "Expected Name expression but got {expr:?}"
                    );
                    if let ast::Expr::Id(name) = &**expr {
                        assert_eq!(name.as_str(), "id");
                    }
                    assert!(alias.is_none());
                } else {
                    panic!("Expected expression result column for first column");
                }

                // Second column should be 'name'
                if let ast::ResultColumn::Expr(expr, alias) = &columns[1] {
                    assert!(
                        matches!(**expr, ast::Expr::Id(_)),
                        "Expected Name expression but got {expr:?}"
                    );
                    if let ast::Expr::Id(name) = &**expr {
                        assert_eq!(name.as_str(), "name");
                    }
                    assert!(alias.is_none());
                } else {
                    panic!("Expected expression result column for second column");
                }

                // Should have FROM clause
                assert!(from.is_some());
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected select query");
        }
    }

    #[test]
    fn test_qualified_column_expressions() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT users.id, t.name FROM users t";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { columns, from, .. } = &select.body.select {
                // Should have two result columns: users.id, t.name
                assert_eq!(columns.len(), 2);

                // First column should be 'users.id'
                if let ast::ResultColumn::Expr(expr, alias) = &columns[0] {
                    assert!(
                        matches!(**expr, ast::Expr::Qualified(_, _)),
                        "Expected Qualified expression but got {expr:?}"
                    );
                    if let ast::Expr::Qualified(table_name, col_name) = &**expr {
                        assert_eq!(table_name.as_str(), "users");
                        assert_eq!(col_name.as_str(), "id");
                    }
                    assert!(alias.is_none());
                } else {
                    panic!("Expected expression result column for first qualified column");
                }

                // Second column should be 't.name'
                if let ast::ResultColumn::Expr(expr, alias) = &columns[1] {
                    assert!(
                        matches!(**expr, ast::Expr::Qualified(_, _)),
                        "Expected Qualified expression but got {expr:?}"
                    );
                    if let ast::Expr::Qualified(table_name, col_name) = &**expr {
                        assert_eq!(table_name.as_str(), "t");
                        assert_eq!(col_name.as_str(), "name");
                    }
                    assert!(alias.is_none());
                } else {
                    panic!("Expected expression result column for second qualified column");
                }

                // Should have FROM clause
                assert!(from.is_some());
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected select query");
        }
    }

    #[test]
    fn test_select_with_where_clause() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE id = 1";
        let parse_result = crate::parse(sql).unwrap();
        let ast::Stmt::Select(select) = translator.translate(&parse_result).unwrap() else {
            panic!("Expected select query");
        };
        let ast::OneSelect::Select {
            columns,
            from,
            where_clause,
            ..
        } = &select.body.select
        else {
            panic!("Expected OneSelect::Select");
        };
        assert_eq!(columns.len(), 1);
        assert!(matches!(columns[0], ast::ResultColumn::Star));
        assert!(from.is_some());
        // The operator keeps its name: the typer finds it in pg_operator.
        assert_eq!(
            where_clause.as_deref(),
            Some(&unresolved(ast::Unresolved::Operator {
                name: ast::OperatorName::unqualified("="),
                left: Some(ast::Expr::Id(exact_name("id"))),
                right: ast::Expr::Literal(ast::Literal::Numeric("1".to_string())),
            }))
        );
    }

    #[test]
    fn test_comprehensive_translation() {
        let translator = PostgreSQLTranslator::new();

        // Test various PostgreSQL to Turso AST translations
        let test_cases = vec![
            ("SELECT * FROM sqlite_master", "SELECT * with no WHERE"),
            (
                "SELECT name FROM pg_tables WHERE name = 'users'",
                "SELECT with WHERE and table mapping",
            ),
            (
                "SELECT id, name, age FROM users WHERE age > 18",
                "SELECT multiple columns with WHERE",
            ),
            ("SELECT 'hello', 42 FROM users", "SELECT with literals"),
        ];

        for (sql, description) in test_cases {
            println!("Testing: {description}");
            let parse_result = crate::parse(sql).unwrap();
            let translated = translator.translate(&parse_result);
            assert!(
                translated.is_ok(),
                "Failed to translate: {sql} ({description})"
            );

            if let Ok(ast::Stmt::Select(select)) = translated {
                // Verify it's a valid Select AST
                match &select.body.select {
                    ast::OneSelect::Select { columns, .. } => {
                        assert!(!columns.is_empty(), "No columns in result for: {sql}");
                    }
                    _ => panic!("Expected OneSelect::Select for: {sql}"),
                }
            }
        }
    }

    #[test]
    fn test_bool_expr_and_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE age > 18 AND name = 'John'";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                assert!(where_clause.is_some());
                if let Some(where_expr) = where_clause {
                    // Should be a binary AND expression
                    assert!(
                        matches!(**where_expr, ast::Expr::Binary(_, ast::Operator::And, _)),
                        "Expected AND expression"
                    );
                }
            }
        }
    }

    #[test]
    fn test_bool_expr_or_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE age > 18 OR name = 'John'";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                assert!(where_clause.is_some());
                if let Some(where_expr) = where_clause {
                    // Should be a binary OR expression
                    assert!(
                        matches!(**where_expr, ast::Expr::Binary(_, ast::Operator::Or, _)),
                        "Expected OR expression"
                    );
                }
            }
        }
    }

    #[test]
    fn test_in_list_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE type IN ('admin', 'user', 'guest')";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result);
        assert!(translated.is_ok());

        if let Ok(ast::Stmt::Select(select)) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                assert!(where_clause.is_some());
                if let Some(where_expr) = where_clause {
                    // Should be an InList expression
                    if let ast::Expr::InList { lhs, not, rhs } = &**where_expr {
                        assert!(!not, "Should not be NOT IN");
                        assert_eq!(rhs.len(), 3, "Should have 3 values in the IN list");

                        // Check that lhs is a column reference
                        assert!(
                            matches!(**lhs, ast::Expr::Id(_)),
                            "Left side should be a column name"
                        );

                        // Check that the list values are literals
                        for value in rhs {
                            assert!(
                                matches!(**value, ast::Expr::Literal(_)),
                                "IN list values should be literals"
                            );
                        }
                    } else {
                        panic!("Expected InList expression but got: {where_expr:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_complex_schema_query_translation() {
        let where_expr = where_clause_of(
            "SELECT type, name FROM sqlite_schema WHERE type IN ('table', 'index', 'view') AND name NOT LIKE 'sqlite_%'",
        );
        let ast::Expr::Binary(left, ast::Operator::And, right) = &where_expr else {
            panic!("WHERE clause should be AND, got {where_expr:?}");
        };
        // Each side keeps its grouping when the expression is written as SQL.
        let (ast::Expr::Parenthesized(left), ast::Expr::Parenthesized(right)) = (&**left, &**right)
        else {
            panic!("Both sides of AND should be parenthesized");
        };
        assert!(
            matches!(&left[..], [inner] if matches!(**inner, ast::Expr::InList { not: false, .. })),
            "Left side should be IN list"
        );
        let [right] = &right[..] else {
            panic!("one expression in the parentheses");
        };
        let ast::Expr::Unresolved(right) = &**right else {
            panic!("Right side should be an operator, got {right:?}");
        };
        assert!(
            matches!(&**right, ast::Unresolved::Operator { name, .. } if name.name == "!~~"),
            "Right side should be NOT LIKE, got {right:?}"
        );
    }

    #[test]
    fn test_group_by_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT age, COUNT(*) FROM users GROUP BY age";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { group_by, .. } = &select.body.select {
                let gb = group_by.as_ref().expect("Should have GROUP BY");
                assert_eq!(gb.exprs.len(), 1);
                assert!(gb.having.is_none());
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_group_by_having_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT age, COUNT(*) FROM users GROUP BY age HAVING COUNT(*) > 1";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { group_by, .. } = &select.body.select {
                let gb = group_by.as_ref().expect("Should have GROUP BY");
                assert_eq!(gb.exprs.len(), 1);
                assert!(gb.having.is_some(), "Should have HAVING clause");
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_distinct_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT DISTINCT name FROM users";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { distinctness, .. } = &select.body.select {
                assert!(
                    matches!(distinctness, Some(ast::SelectDistinctness::Distinct)),
                    "Should have DISTINCT"
                );
            } else {
                panic!("Expected OneSelect::Select");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_limit_offset_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users LIMIT 10 OFFSET 5";
        let parse_result = crate::parse(sql).unwrap();
        let translated = translator.translate(&parse_result).unwrap();

        if let ast::Stmt::Select(select) = translated {
            let limit = select.limit.as_ref().expect("Should have LIMIT");
            assert!(limit.offset.is_some(), "Should have OFFSET");
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_begin_commit_rollback_translation() {
        let translator = PostgreSQLTranslator::new();

        let begin = crate::parse("BEGIN").unwrap();
        assert!(matches!(
            translator.translate(&begin).unwrap(),
            ast::Stmt::Begin {
                typ: Some(ast::TransactionType::Concurrent),
                ..
            }
        ));

        let commit = crate::parse("COMMIT").unwrap();
        assert!(matches!(
            translator.translate(&commit).unwrap(),
            ast::Stmt::Commit { .. }
        ));

        let rollback = crate::parse("ROLLBACK").unwrap();
        assert!(matches!(
            translator.translate(&rollback).unwrap(),
            ast::Stmt::Rollback { .. }
        ));
    }

    #[test]
    fn test_drop_table_translation() {
        let translator = PostgreSQLTranslator::new();

        let sql = "DROP TABLE users";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        if let ast::Stmt::DropTable {
            if_exists,
            tbl_name,
        } = translated
        {
            assert!(!if_exists);
            assert_eq!(tbl_name.name.as_str(), "users");
        } else {
            panic!("Expected DropTable");
        }

        let sql = "DROP TABLE IF EXISTS users";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        if let ast::Stmt::DropTable { if_exists, .. } = translated {
            assert!(if_exists);
        } else {
            panic!("Expected DropTable");
        }
    }

    #[test]
    fn test_insert_on_conflict_do_nothing() {
        let translator = PostgreSQLTranslator::new();
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice') ON CONFLICT (id) DO NOTHING";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert { body, .. } = translated {
            if let ast::InsertBody::Select(_, upsert) = body {
                let upsert = upsert.expect("Should have ON CONFLICT");
                assert!(matches!(upsert.do_clause, ast::UpsertDo::Nothing));
                let index = upsert.index.as_ref().expect("Should have conflict target");
                assert_eq!(index.targets.len(), 1);
            } else {
                panic!("Expected InsertBody::Select");
            }
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_insert_on_conflict_do_update() {
        let translator = PostgreSQLTranslator::new();
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice') ON CONFLICT (id) DO UPDATE SET name = 'Bob'";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert { body, .. } = translated {
            if let ast::InsertBody::Select(_, upsert) = body {
                let upsert = upsert.expect("Should have ON CONFLICT");
                if let ast::UpsertDo::Set { sets, .. } = &upsert.do_clause {
                    assert_eq!(sets.len(), 1);
                    assert_eq!(sets[0].col_names[0].as_str(), "name");
                } else {
                    panic!("Expected UpsertDo::Set");
                }
            } else {
                panic!("Expected InsertBody::Select");
            }
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_insert_returning() {
        let translator = PostgreSQLTranslator::new();
        let sql = "INSERT INTO users (name) VALUES ('Alice') RETURNING id, name";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert { returning, .. } = translated {
            assert_eq!(returning.len(), 2);
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_update_returning() {
        let translator = PostgreSQLTranslator::new();
        let sql = "UPDATE users SET name = 'Bob' WHERE id = 1 RETURNING *";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Update(update) = translated {
            assert_eq!(update.returning.len(), 1);
            assert!(matches!(update.returning[0], ast::ResultColumn::Star));
        } else {
            panic!("Expected Update");
        }
    }

    #[test]
    fn test_delete_returning() {
        let translator = PostgreSQLTranslator::new();
        let sql = "DELETE FROM users WHERE id = 1 RETURNING id, name";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Delete { returning, .. } = translated {
            assert_eq!(returning.len(), 2);
        } else {
            panic!("Expected Delete");
        }
    }

    #[test]
    fn test_parameterized_insert() {
        let translator = PostgreSQLTranslator::new();
        let sql = "INSERT INTO users (id, name, age) VALUES ($1, $2, $3)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert {
            tbl_name,
            columns,
            body,
            ..
        } = translated
        {
            assert_eq!(tbl_name.name.as_str(), "users");
            assert_eq!(columns.len(), 3);
            // Verify the body has VALUES with $1, $2, $3 parameters
            if let ast::InsertBody::Select(select, _) = body {
                if let ast::OneSelect::Values(rows) = &select.body.select {
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].len(), 3);
                } else {
                    panic!("Expected Values");
                }
            } else {
                panic!("Expected Select body");
            }
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_parameterized_select() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE age > $1 AND name = $2";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        // Should translate successfully without errors
        assert!(matches!(translated, ast::Stmt::Select(_)));
    }

    #[test]
    fn test_parameterized_update() {
        let translator = PostgreSQLTranslator::new();
        let sql = "UPDATE users SET age = $1 WHERE id = $2";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        assert!(matches!(translated, ast::Stmt::Update { .. }));
    }

    #[test]
    fn test_parameterized_delete() {
        let translator = PostgreSQLTranslator::new();
        let sql = "DELETE FROM users WHERE id = $1";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        assert!(matches!(translated, ast::Stmt::Delete { .. }));
    }

    #[test]
    fn test_insert_with_default_values() {
        let translator = PostgreSQLTranslator::new();
        // Drizzle generates DEFAULT for columns with default values
        let sql = "INSERT INTO users (id, name, verified, jsonb) VALUES ($1, $2, default, default)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert { columns, body, .. } = translated {
            // DEFAULT columns should be stripped
            assert_eq!(columns.len(), 2, "should only have id and name columns");
            assert_eq!(columns[0].as_str(), "id");
            assert_eq!(columns[1].as_str(), "name");
            // VALUES should also have 2 entries per row
            if let ast::InsertBody::Select(select, _) = body {
                if let ast::OneSelect::Values(rows) = &select.body.select {
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].len(), 2, "should only have 2 values per row");
                } else {
                    panic!("Expected Values");
                }
            }
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_insert_multi_row_with_defaults() {
        let translator = PostgreSQLTranslator::new();
        let sql = "INSERT INTO t (a, b, c) VALUES ($1, default, $2), ($3, default, $4)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Insert { columns, body, .. } = translated {
            assert_eq!(columns.len(), 2, "column b should be stripped");
            assert_eq!(columns[0].as_str(), "a");
            assert_eq!(columns[1].as_str(), "c");
            if let ast::InsertBody::Select(select, _) = body {
                if let ast::OneSelect::Values(rows) = &select.body.select {
                    assert_eq!(rows.len(), 2);
                    assert_eq!(rows[0].len(), 2);
                    assert_eq!(rows[1].len(), 2);
                } else {
                    panic!("Expected Values");
                }
            }
        } else {
            panic!("Expected Insert");
        }
    }

    #[test]
    fn test_cte_simple() {
        let translator = PostgreSQLTranslator::new();
        let sql = "WITH sq AS (SELECT 1 AS val) SELECT val FROM sq";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            assert!(select.with.is_some(), "WITH clause should be present");
            let with = select.with.unwrap();
            assert_eq!(with.ctes.len(), 1);
            assert_eq!(with.ctes[0].tbl_name.as_str(), "sq");
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_cte_multiple() {
        let translator = PostgreSQLTranslator::new();
        let sql = "WITH a AS (SELECT 1 AS x), b AS (SELECT 2 AS y) SELECT x, y FROM a, b";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            let with = select.with.unwrap();
            assert_eq!(with.ctes.len(), 2);
            assert_eq!(with.ctes[0].tbl_name.as_str(), "a");
            assert_eq!(with.ctes[1].tbl_name.as_str(), "b");
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_exists_subquery() {
        let translator = PostgreSQLTranslator::new();
        let sql =
            r#"SELECT name FROM users WHERE EXISTS (SELECT 1 FROM users WHERE name = 'Alice')"#;
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            let one_select = &select.body.select;
            if let ast::OneSelect::Select { where_clause, .. } = one_select {
                let where_expr = where_clause.as_ref().expect("Should have WHERE clause");
                assert!(
                    matches!(where_expr.as_ref(), ast::Expr::Exists(_)),
                    "Expected Exists expression"
                );
            } else {
                panic!("Expected Select variant");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_scalar_subquery() {
        let where_expr = where_clause_of(
            "SELECT name FROM users WHERE salary > (SELECT AVG(salary) FROM users)",
        );
        let ast::Expr::Unresolved(where_expr) = &where_expr else {
            panic!("Expected an operator, got: {where_expr:?}");
        };
        let ast::Unresolved::Operator { name, right, .. } = &**where_expr else {
            panic!("Expected an operator, got: {where_expr:?}");
        };
        assert_eq!(name.name, ">");
        assert!(
            matches!(right, ast::Expr::Subquery(_)),
            "Expected Subquery expression on RHS"
        );
    }

    #[test]
    fn test_in_subquery() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT name FROM users WHERE id IN (SELECT user_id FROM orders)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            let one_select = &select.body.select;
            if let ast::OneSelect::Select { where_clause, .. } = one_select {
                let where_expr = where_clause.as_ref().expect("Should have WHERE clause");
                assert!(
                    matches!(where_expr.as_ref(), ast::Expr::InSelect { not: false, .. }),
                    "Expected InSelect expression"
                );
            } else {
                panic!("Expected Select variant");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_join_after_a_comma_keeps_its_order() {
        let translator = PostgreSQLTranslator::new();
        for (sql, expected) in [
            (
                "SELECT * FROM a, b JOIN c ON b.y < c.z",
                "SELECT * FROM a, b INNER JOIN c ON b.y < c.z",
            ),
            (
                "SELECT * FROM a, b CROSS JOIN c",
                "SELECT * FROM a, b INNER JOIN c",
            ),
            (
                "SELECT * FROM a, b CROSS JOIN LATERAL (SELECT a.x, b.y) s",
                "SELECT * FROM a, b INNER JOIN LATERAL (SELECT a.x, b.y) s",
            ),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = translator.translate(&parsed).unwrap();
            assert_eq!(translated.to_string(), expected);
        }
    }

    #[test]
    fn test_lateral_subquery() {
        let translator = PostgreSQLTranslator::new();
        for (sql, expected) in [
            (
                "SELECT * FROM t1, LATERAL (SELECT t1.a) s",
                "SELECT * FROM t1, LATERAL (SELECT t1.a) s",
            ),
            (
                "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT t1.a) s ON true",
                "SELECT * FROM t1 LEFT OUTER JOIN LATERAL (SELECT t1.a) s ON TRUE",
            ),
            (
                "SELECT * FROM t1, (SELECT 1) s",
                "SELECT * FROM t1, (SELECT 1) s",
            ),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = translator.translate(&parsed).unwrap();
            assert_eq!(translated.to_string(), expected);
        }
    }

    #[test]
    fn test_right_or_full_join_after_a_comma_is_rejected() {
        let translator = PostgreSQLTranslator::new();
        for sql in [
            "SELECT * FROM a, b RIGHT JOIN c ON true",
            "SELECT * FROM a, b FULL JOIN c ON true",
            "SELECT * FROM a, b JOIN c ON true RIGHT JOIN d ON true",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = translator.translate(&parsed).unwrap_err();
            assert_eq!(
                err.to_string(),
                "RIGHT and FULL joins after a comma in FROM are not supported",
                "{sql}"
            );
        }
    }

    #[test]
    fn test_join_subquery() {
        let translator = PostgreSQLTranslator::new();
        let sql = r#"SELECT c.name, sq.cnt FROM cities c LEFT JOIN (SELECT city_id, count(*) as cnt FROM users GROUP BY city_id) sq ON c.id = sq.city_id"#;
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            let one_select = &select.body.select;
            if let ast::OneSelect::Select { from, .. } = one_select {
                let from_clause = from.as_ref().expect("Should have FROM clause");
                assert_eq!(from_clause.joins.len(), 1, "Should have one join");
                let join = &from_clause.joins[0];
                assert!(
                    matches!(
                        join.table.as_ref(),
                        ast::SelectTable::Select { alias: Some(_), .. }
                    ),
                    "Join RHS should be a subquery with alias"
                );
            } else {
                panic!("Expected Select variant");
            }
        } else {
            panic!("Expected Select");
        }
    }

    #[test]
    fn test_offset_without_limit() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users OFFSET 5";
        let parsed = crate::parse(sql).unwrap();
        let ast::Stmt::Select(select) = translator.translate(&parsed).unwrap() else {
            panic!("Expected Select");
        };
        // OFFSET without LIMIT has a NULL count, which means no limit.
        assert_eq!(
            select.limit,
            Some(ast::Limit {
                expr: Box::new(ast::Expr::Literal(ast::Literal::Null)),
                offset: Some(Box::new(ast::Expr::Literal(ast::Literal::Numeric(
                    "5".to_string()
                )))),
            })
        );
    }

    #[test]
    fn test_between_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM users WHERE age BETWEEN 18 AND 65";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                let w = where_clause.as_ref().expect("should have WHERE");
                assert!(
                    matches!(&**w, ast::Expr::Between { not: false, .. }),
                    "Expected BETWEEN expression, got: {w:?}"
                );
            } else {
                panic!("Expected Select variant");
            }
        }
    }

    #[test]
    fn test_not_between_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM t WHERE x NOT BETWEEN 1 AND 10";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                let w = where_clause.as_ref().unwrap();
                assert!(matches!(&**w, ast::Expr::Between { not: true, .. }));
            }
        }
    }

    #[test]
    fn test_is_distinct_from_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM t WHERE a IS DISTINCT FROM b";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                let w = where_clause.as_ref().unwrap();
                assert!(
                    matches!(&**w, ast::Expr::Binary(_, ast::Operator::IsNot, _)),
                    "IS DISTINCT FROM should map to IS NOT, got: {w:?}"
                );
            }
        }
    }

    #[test]
    fn test_is_not_distinct_from_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT * FROM t WHERE a IS NOT DISTINCT FROM b";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { where_clause, .. } = &select.body.select {
                let w = where_clause.as_ref().unwrap();
                assert!(matches!(&**w, ast::Expr::Binary(_, ast::Operator::Is, _)));
            }
        }
    }

    #[test]
    fn test_drop_view_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "DROP VIEW IF EXISTS my_view";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        assert!(
            matches!(
                translated,
                ast::Stmt::DropView {
                    if_exists: true,
                    ..
                }
            ),
            "Expected DropView with IF EXISTS"
        );
    }

    #[test]
    fn test_savepoint_translation() {
        let translator = PostgreSQLTranslator::new();

        let sql = "SAVEPOINT sp1";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        if let ast::Stmt::Savepoint { name } = &translated {
            assert_eq!(name.as_str(), "sp1");
        } else {
            panic!("Expected Savepoint, got: {translated:?}");
        }

        let sql = "RELEASE SAVEPOINT sp1";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        if let ast::Stmt::Release { name } = &translated {
            assert_eq!(name.as_str(), "sp1");
        } else {
            panic!("Expected Release, got: {translated:?}");
        }

        let sql = "ROLLBACK TO SAVEPOINT sp1";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        if let ast::Stmt::Rollback { savepoint_name, .. } = &translated {
            assert_eq!(savepoint_name.as_ref().unwrap().as_str(), "sp1");
        } else {
            panic!("Expected Rollback with savepoint, got: {translated:?}");
        }
    }

    #[test]
    fn test_truncate_translation() {
        let translator = PostgreSQLTranslator::new();
        let sql = "TRUNCATE TABLE users";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Delete {
            tbl_name,
            where_clause,
            truncate,
            ..
        } = translated
        {
            assert_eq!(tbl_name.name.as_str(), "users");
            assert!(where_clause.is_none(), "TRUNCATE should have no WHERE");
            assert!(truncate, "TRUNCATE should need the TRUNCATE privilege");
        } else {
            panic!("Expected Delete for TRUNCATE, got: {translated:?}");
        }
    }

    #[test]
    fn test_function_within_group_order_is_translated() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM test";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        let ast::Stmt::Select(select) = translated else {
            panic!("expected select statement");
        };
        let ast::OneSelect::Select { columns, .. } = &select.body.select else {
            panic!("expected select body");
        };
        let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
            panic!("expected result column");
        };
        let ast::Expr::FunctionCall {
            order_by,
            within_group,
            ..
        } = expr.as_ref()
        else {
            panic!("expected function call");
        };
        let [sorted_column] = within_group.as_slice() else {
            panic!("expected single sorted column");
        };
        let ast::Expr::Id(name) = sorted_column.expr.as_ref() else {
            panic!("expected id");
        };

        assert_eq!(name.as_str(), "x");
        assert!(order_by.is_empty());
    }

    #[test]
    fn test_function_argument_order_is_translated() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT array_agg(x ORDER BY y) FROM test";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        let ast::Stmt::Select(select) = translated else {
            panic!("expected select statement");
        };
        let ast::OneSelect::Select { columns, .. } = &select.body.select else {
            panic!("expected select body");
        };
        let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
            panic!("expected result column");
        };
        let ast::Expr::FunctionCall {
            order_by,
            within_group,
            ..
        } = expr.as_ref()
        else {
            panic!("expected function call");
        };
        let [sorted_column] = order_by.as_slice() else {
            panic!("expected single sorted column");
        };
        let ast::Expr::Id(name) = sorted_column.expr.as_ref() else {
            panic!("expected id");
        };

        assert_eq!(name.as_str(), "y");
        assert!(within_group.is_empty());
    }

    #[test]
    fn test_function_passthrough_string_agg() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT string_agg(name, ', ') FROM users";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { columns, .. } = &select.body.select {
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { name, .. } = &**expr {
                        assert_eq!(
                            name.as_str(),
                            "string_agg",
                            "string_agg should pass through (resolved in core/function.rs)"
                        );
                    } else {
                        panic!("Expected FunctionCall");
                    }
                }
            }
        }
    }

    #[test]
    fn test_function_passthrough_concat() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT concat(a, b, c) FROM t";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { columns, .. } = &select.body.select {
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { name, args, .. } = &**expr {
                        assert_eq!(
                            name.as_str(),
                            "concat",
                            "concat should pass through (resolved in core/function.rs)"
                        );
                        assert_eq!(args.len(), 3);
                    } else {
                        panic!("Expected FunctionCall, got: {expr:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_function_passthrough_now() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT now()";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { columns, .. } = &select.body.select {
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { name, .. } = &**expr {
                        assert_eq!(
                            name.as_str(),
                            "now",
                            "now() should pass through as registered scalar"
                        );
                    } else {
                        panic!("Expected FunctionCall");
                    }
                }
            }
        }
    }

    #[test]
    fn test_function_passthrough_char_length() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT char_length(name) FROM t";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { columns, .. } = &select.body.select {
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { name, .. } = &**expr {
                        assert_eq!(
                            name.as_str(),
                            "char_length",
                            "char_length should pass through (resolved in core/function.rs)"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_function_passthrough_gen_random_uuid() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT gen_random_uuid()";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { columns, .. } = &select.body.select {
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { name, .. } = &**expr {
                        // gen_random_uuid is registered as a scalar function,
                        // not remapped at the AST level.
                        assert_eq!(name.as_str(), "gen_random_uuid");
                    }
                }
            }
        }
    }

    #[test]
    fn test_alter_table_alter_column_type() {
        assert_not_supported(
            "ALTER TABLE users ALTER COLUMN age TYPE bigint",
            "ALTER COLUMN ... TYPE",
        );
    }

    /// Extract the WHERE clause of a translated single SELECT.
    fn where_clause_of(sql: &str) -> ast::Expr {
        let translator = PostgreSQLTranslator::new();
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();
        let ast::Stmt::Select(select) = translated else {
            panic!("Expected Select statement");
        };
        let ast::OneSelect::Select { where_clause, .. } = &select.body.select else {
            panic!("Expected Select variant");
        };
        *where_clause
            .as_ref()
            .expect("Expected WHERE clause")
            .clone()
    }

    #[test]
    fn explain_translates_to_the_query_plan_of_the_engine() {
        let translator = PostgreSQLTranslator::new();
        let parsed = crate::parse("EXPLAIN SELECT 1").unwrap();
        let translated = translator.translate_with_prereqs(&parsed).unwrap();
        assert!(matches!(translated.cmd, ast::Cmd::ExplainQueryPlan { .. }));
    }

    #[test]
    fn explain_with_options_is_not_supported() {
        let translator = PostgreSQLTranslator::new();
        for sql in [
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN VERBOSE SELECT 1",
            "EXPLAIN (COSTS OFF) SELECT 1",
            "EXPLAIN (FORMAT JSON) SELECT 1",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = translator.translate_with_prereqs(&parsed).unwrap_err();
            assert_eq!(
                err.to_string(),
                "EXPLAIN with options is not supported",
                "{sql}"
            );
        }
    }

    #[test]
    fn create_materialized_view_is_not_supported() {
        let translator = PostgreSQLTranslator::new();
        let sql = "CREATE MATERIALIZED VIEW totals AS SELECT 1";
        let parsed = crate::parse(sql).unwrap();
        let error = translator.translate(&parsed).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("CREATE MATERIALIZED VIEW is not supported"),
            "{error}"
        );
    }

    #[test]
    fn test_drop_materialized_view() {
        let translator = PostgreSQLTranslator::new();
        let sql = "DROP MATERIALIZED VIEW my_view";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        match translated {
            ast::Stmt::DropView {
                if_exists,
                view_name,
            } => {
                assert!(!if_exists);
                assert_eq!(view_name.name.as_str(), "my_view");
            }
            other => panic!("Expected DropView, got: {other:?}"),
        }
    }

    #[test]
    fn test_refresh_materialized_view() {
        let sql = "REFRESH MATERIALIZED VIEW my_view";
        let parsed = crate::parse(sql).unwrap();
        // REFRESH is intercepted in pg_dispatch, but the translator should not error
        // if it encounters it — it falls to the catch-all arm.
        // For this test, just verify parsing succeeds.
        assert!(!parsed.protobuf.nodes().is_empty());
    }

    // -----------------------------------------------------------------------
    // Named windows
    // -----------------------------------------------------------------------

    #[test]
    fn test_named_window_basic() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT SUM(x) OVER w FROM t WINDOW w AS (PARTITION BY y)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select {
                window_clause,
                columns,
                ..
            } = &select.body.select
            {
                // WINDOW clause should have one definition
                assert_eq!(window_clause.len(), 1);
                assert_eq!(window_clause[0].name.as_str(), "w");
                assert_eq!(window_clause[0].window.partition_by.len(), 1);
                assert!(window_clause[0].window.order_by.is_empty());

                // The function should reference the named window
                if let ast::ResultColumn::Expr(expr, _) = &columns[0] {
                    if let ast::Expr::FunctionCall { filter_over, .. } = &**expr {
                        assert!(
                            matches!(filter_over.over_clause.as_deref(), Some(ast::Over::Name(n)) if n.as_str() == "w"),
                            "Expected Over::Name(\"w\"), got: {:?}",
                            filter_over.over_clause
                        );
                    } else {
                        panic!("Expected FunctionCall");
                    }
                }
            } else {
                panic!("Expected Select");
            }
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_create_index_nulls_ordering() {
        let translator = PostgreSQLTranslator::new();

        let cases = [
            ("CREATE INDEX i ON t (a)", Some(ast::NullsOrder::Last)),
            (
                "CREATE INDEX i ON t (a NULLS FIRST)",
                Some(ast::NullsOrder::First),
            ),
            (
                "CREATE INDEX i ON t (a NULLS LAST)",
                Some(ast::NullsOrder::Last),
            ),
            ("CREATE INDEX i ON t (a ASC)", Some(ast::NullsOrder::Last)),
            (
                "CREATE INDEX i ON t (a ASC NULLS FIRST)",
                Some(ast::NullsOrder::First),
            ),
            (
                "CREATE INDEX i ON t (a ASC NULLS LAST)",
                Some(ast::NullsOrder::Last),
            ),
            ("CREATE INDEX i ON t (a DESC)", Some(ast::NullsOrder::First)),
            (
                "CREATE INDEX i ON t (a DESC NULLS FIRST)",
                Some(ast::NullsOrder::First),
            ),
            (
                "CREATE INDEX i ON t (a DESC NULLS LAST)",
                Some(ast::NullsOrder::Last),
            ),
        ];

        for (sql, expected_nulls) in cases {
            let parsed = crate::parse(sql).unwrap();
            let translated = translator.translate(&parsed).unwrap();
            let ast::Stmt::CreateIndex { columns, .. } = translated else {
                panic!("expected CREATE INDEX statement for {sql}");
            };
            assert_eq!(columns.len(), 1, "for {sql}");
            assert_eq!(columns[0].nulls, expected_nulls, "for {sql}");
        }
    }

    #[test]
    fn test_order_by_nulls_ordering() {
        let translator = PostgreSQLTranslator::new();

        let cases = [
            ("SELECT * FROM t ORDER BY a", Some(ast::NullsOrder::Last)),
            (
                "SELECT * FROM t ORDER BY a ASC",
                Some(ast::NullsOrder::Last),
            ),
            (
                "SELECT * FROM t ORDER BY a DESC",
                Some(ast::NullsOrder::First),
            ),
            (
                "SELECT * FROM t ORDER BY a NULLS FIRST",
                Some(ast::NullsOrder::First),
            ),
            (
                "SELECT * FROM t ORDER BY a NULLS LAST",
                Some(ast::NullsOrder::Last),
            ),
            (
                "SELECT * FROM t ORDER BY a DESC NULLS FIRST",
                Some(ast::NullsOrder::First),
            ),
            (
                "SELECT * FROM t ORDER BY a ASC NULLS LAST",
                Some(ast::NullsOrder::Last),
            ),
        ];

        for (sql, expected_nulls) in cases {
            let parsed = crate::parse(sql).unwrap();
            let translated = translator.translate(&parsed).unwrap();
            let ast::Stmt::Select(select) = translated else {
                panic!("expected Select statement for {sql}");
            };
            assert_eq!(select.order_by.len(), 1, "for {sql}");
            assert_eq!(select.order_by[0].nulls, expected_nulls, "for {sql}");
        }
    }

    #[test]
    fn test_compound_select_order_by_nulls_ordering() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT a FROM t1 UNION SELECT a FROM t2 ORDER BY a NULLS LAST";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        let ast::Stmt::Select(select) = translated else {
            panic!("expected Select statement");
        };
        assert_eq!(select.body.compounds.len(), 1, "expected one UNION arm");
        assert_eq!(select.order_by.len(), 1);
        assert_eq!(select.order_by[0].nulls, Some(ast::NullsOrder::Last));
    }

    #[test]
    fn test_values_order_by_nulls_ordering() {
        let translator = PostgreSQLTranslator::new();
        let sql = "VALUES (1), (NULL), (2) ORDER BY 1 NULLS LAST";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        let ast::Stmt::Select(select) = translated else {
            panic!("expected Select statement");
        };
        assert!(
            matches!(select.body.select, ast::OneSelect::Values(_)),
            "expected a VALUES body, got {:?}",
            select.body.select
        );
        assert_eq!(select.order_by.len(), 1);
        assert_eq!(select.order_by[0].nulls, Some(ast::NullsOrder::Last));
    }

    #[test]
    fn test_window_order_by_nulls_ordering() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT ROW_NUMBER() OVER (ORDER BY salary NULLS LAST) FROM t";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        let ast::Stmt::Select(select) = translated else {
            panic!("expected Select statement");
        };
        let ast::OneSelect::Select { columns, .. } = &select.body.select else {
            panic!("expected Select body");
        };
        let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
            panic!("expected expression result column");
        };
        let ast::Expr::FunctionCall { filter_over, .. } = expr.as_ref() else {
            panic!("expected function call expression, got {expr:?}");
        };
        let Some(ast::Over::Window(window)) = filter_over.over_clause.as_deref() else {
            panic!(
                "expected inline OVER window, got {:?}",
                filter_over.over_clause
            );
        };
        assert_eq!(window.order_by.len(), 1);
        assert_eq!(window.order_by[0].nulls, Some(ast::NullsOrder::Last));
    }

    #[test]
    fn test_named_window_with_order_by() {
        let translator = PostgreSQLTranslator::new();
        let sql =
            "SELECT ROW_NUMBER() OVER w FROM t WINDOW w AS (PARTITION BY dept ORDER BY salary)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { window_clause, .. } = &select.body.select {
                assert_eq!(window_clause.len(), 1);
                assert_eq!(window_clause[0].name.as_str(), "w");
                assert_eq!(window_clause[0].window.partition_by.len(), 1);
                assert_eq!(window_clause[0].window.order_by.len(), 1);
            }
        }
    }

    #[test]
    fn test_multiple_named_windows() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT SUM(x) OVER w1, AVG(x) OVER w2 FROM t \
                   WINDOW w1 AS (PARTITION BY a), w2 AS (ORDER BY b)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { window_clause, .. } = &select.body.select {
                assert_eq!(window_clause.len(), 2);
                assert_eq!(window_clause[0].name.as_str(), "w1");
                assert_eq!(window_clause[0].window.partition_by.len(), 1);
                assert!(window_clause[0].window.order_by.is_empty());
                assert_eq!(window_clause[1].name.as_str(), "w2");
                assert!(window_clause[1].window.partition_by.is_empty());
                assert_eq!(window_clause[1].window.order_by.len(), 1);
            }
        }
    }

    #[test]
    fn test_named_window_with_frame() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT SUM(x) OVER w FROM t \
                   WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { window_clause, .. } = &select.body.select {
                assert_eq!(window_clause.len(), 1);
                assert!(window_clause[0].window.frame_clause.is_some());
                let frame = window_clause[0].window.frame_clause.as_ref().unwrap();
                assert_eq!(frame.mode, ast::FrameMode::Rows);
            }
        }
    }

    #[test]
    fn test_named_window_inheritance() {
        let translator = PostgreSQLTranslator::new();
        // w2 inherits from w1 and adds ORDER BY
        let sql = "SELECT SUM(x) OVER w2 FROM t \
                   WINDOW w1 AS (PARTITION BY dept), w2 AS (w1 ORDER BY salary)";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { window_clause, .. } = &select.body.select {
                assert_eq!(window_clause.len(), 2);
                // w1 has no base
                assert!(window_clause[0].window.base.is_none());
                // w2 inherits from w1
                assert_eq!(
                    window_clause[1].window.base.as_ref().map(|n| n.as_str()),
                    Some("w1")
                );
                assert_eq!(window_clause[1].window.order_by.len(), 1);
            }
        }
    }

    #[test]
    fn test_named_window_empty_over() {
        let translator = PostgreSQLTranslator::new();
        let sql = "SELECT COUNT(*) OVER w FROM t WINDOW w AS ()";
        let parsed = crate::parse(sql).unwrap();
        let translated = translator.translate(&parsed).unwrap();

        if let ast::Stmt::Select(select) = translated {
            if let ast::OneSelect::Select { window_clause, .. } = &select.body.select {
                assert_eq!(window_clause.len(), 1);
                assert_eq!(window_clause[0].name.as_str(), "w");
                assert!(window_clause[0].window.partition_by.is_empty());
                assert!(window_clause[0].window.order_by.is_empty());
                assert!(window_clause[0].window.frame_clause.is_none());
            }
        }
    }

    // -----------------------------------------------------------------------
    // COPY statement translation
    // -----------------------------------------------------------------------

    #[test]
    fn test_copy_translation_is_rejected() {
        let translator = PostgreSQLTranslator::new();
        let sql = "COPY users FROM '/path/to/file.tsv'";
        let parsed = crate::parse(sql).unwrap();
        let err = translator.translate(&parsed).unwrap_err();
        assert!(err
            .to_string()
            .contains("COPY is handled at the postgres frontend layer"));
    }

    #[test]
    fn fail_closed_schema_statements() {
        for (sql, needle) in [
            ("CREATE SCHEMA AUTHORIZATION bob", "AUTHORIZATION"),
            ("CREATE SCHEMA s AUTHORIZATION bob", "AUTHORIZATION"),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = try_extract_create_schema(&parsed)
                .expect_err(sql)
                .to_string();
            assert!(
                err.contains("not supported") && err.contains(needle),
                "{sql}: {err}"
            );
        }
        let parsed = crate::parse("DROP SCHEMA a, b").unwrap();
        assert!(try_extract_drop_schema(&parsed).is_none());
        assert_not_supported("DROP SCHEMA a, b", "several objects");
        let parsed = crate::parse("CREATE SCHEMA IF NOT EXISTS s").unwrap();
        assert!(try_extract_create_schema(&parsed).unwrap().is_some());
    }

    #[test]
    fn fail_closed_refresh_with_no_data() {
        let parsed = crate::parse("REFRESH MATERIALIZED VIEW m WITH NO DATA").unwrap();
        let err = try_extract_refresh_matview(&parsed)
            .unwrap_err()
            .to_string();
        assert!(err.contains("WITH NO DATA"), "{err}");
        for sql in [
            "REFRESH MATERIALIZED VIEW m",
            "REFRESH MATERIALIZED VIEW CONCURRENTLY m WITH DATA",
        ] {
            let stmt = try_extract_refresh_matview(&crate::parse(sql).unwrap()).unwrap();
            assert_eq!(stmt.map(|stmt| stmt.name).as_deref(), Some("m"), "{sql}");
        }
    }

    #[test]
    fn comment_on_names_its_object_and_its_comment() {
        let stmt = |sql: &str| try_extract_comment_on(&crate::parse(sql).unwrap()).unwrap();
        let relation = |kind, schema: Option<&str>, name: &str| PgCommentObject::Relation {
            kind,
            schema: schema.map(str::to_string),
            name: name.to_string(),
        };
        for (sql, object) in [
            (
                "COMMENT ON TABLE s.t IS 'x'",
                relation(ast::RelationKind::Table, Some("s"), "t"),
            ),
            (
                "COMMENT ON VIEW v IS 'x'",
                relation(ast::RelationKind::View, None, "v"),
            ),
            (
                "COMMENT ON MATERIALIZED VIEW mv IS 'x'",
                relation(ast::RelationKind::MaterializedView, None, "mv"),
            ),
            (
                "COMMENT ON INDEX i IS 'x'",
                relation(ast::RelationKind::Index, None, "i"),
            ),
            (
                "COMMENT ON SEQUENCE s IS 'x'",
                relation(ast::RelationKind::Sequence, None, "s"),
            ),
            (
                "COMMENT ON COLUMN s.t.a IS 'x'",
                PgCommentObject::Column {
                    schema: Some("s".to_string()),
                    table: "t".to_string(),
                    column: "a".to_string(),
                },
            ),
            (
                "COMMENT ON SCHEMA sc IS 'x'",
                PgCommentObject::Schema("sc".to_string()),
            ),
            (
                "COMMENT ON EXTENSION pgcrypto IS 'x'",
                PgCommentObject::Extension("pgcrypto".to_string()),
            ),
            (
                "COMMENT ON CONSTRAINT c ON t IS 'x'",
                PgCommentObject::Unsupported("CONSTRAINT"),
            ),
            (
                "COMMENT ON TYPE ty IS 'x'",
                PgCommentObject::Unsupported("TYPE"),
            ),
            (
                "COMMENT ON FUNCTION s.f(int) IS 'x'",
                PgCommentObject::Function(PgFunctionTarget {
                    schema: Some("s".to_string()),
                    name: "f".to_string(),
                    // The grammar writes `int` as `pg_catalog.int4`.
                    argument_types: Some(vec![ast::Type {
                        namespace: Some("pg_catalog".to_string()),
                        name: "int4".to_string(),
                        size: None,
                        array_dimensions: 0,
                    }]),
                }),
            ),
            (
                "COMMENT ON FUNCTION f IS 'x'",
                PgCommentObject::Function(PgFunctionTarget {
                    schema: None,
                    name: "f".to_string(),
                    argument_types: None,
                }),
            ),
            (
                "COMMENT ON ROLE r IS 'x'",
                PgCommentObject::Unsupported("ROLE"),
            ),
            (
                "COMMENT ON LANGUAGE sql IS 'x'",
                PgCommentObject::Unsupported("this kind of object"),
            ),
        ] {
            assert_eq!(stmt(sql).object, object, "{sql}");
            assert_eq!(stmt(sql).comment.as_deref(), Some("x"), "{sql}");
        }
        for sql in ["COMMENT ON TABLE t IS NULL", "COMMENT ON TABLE t IS ''"] {
            assert_eq!(stmt(sql).comment, None, "{sql}");
        }
    }

    #[test]
    fn test_try_extract_copy_from() {
        let parsed = crate::parse("COPY users FROM '/tmp/data.tsv'").unwrap();
        let copy = try_extract_copy_from(&parsed).unwrap().unwrap();
        assert_eq!(copy.table_name, "users");
        assert!(copy.schema_name.is_none());
        assert!(copy.columns.is_none());
        assert_eq!(copy.filename, "/tmp/data.tsv");
        assert!(!copy.header);
        assert!(copy.delimiter.is_none());
        assert!(copy.null_string.is_none());
    }

    #[test]
    fn test_try_extract_copy_from_not_to() {
        let parsed = crate::parse("COPY users TO '/tmp/out.tsv'").unwrap();
        assert!(try_extract_copy_from(&parsed).unwrap().is_none());
    }

    #[test]
    fn test_try_extract_copy_from_not_stdin() {
        let parsed = crate::parse("COPY users FROM STDIN").unwrap();
        assert!(try_extract_copy_from(&parsed).unwrap().is_none());
    }

    #[test]
    fn copy_from_accepts_options_turso_already_follows() {
        for sql in [
            "COPY t FROM '/tmp/d' WITH (ENCODING 'UTF8')",
            "COPY t FROM '/tmp/d' WITH (ENCODING 'utf-8')",
            "COPY t FROM '/tmp/d' WITH (FREEZE false)",
        ] {
            let parsed = crate::parse(sql).unwrap();
            assert!(try_extract_copy_from(&parsed).unwrap().is_some(), "{sql}");
        }
    }

    #[test]
    fn fail_closed_copy_from_options() {
        for (sql, needle) in [
            ("COPY t FROM '/tmp/d' WITH (FORMAT csv)", "FORMAT csv"),
            ("COPY t FROM '/tmp/d' WITH (QUOTE '\"')", "QUOTE"),
            ("COPY t FROM '/tmp/d' WITH (ENCODING 'LATIN1')", "ENCODING"),
            ("COPY t FROM '/tmp/d' WITH (FORCE_NULL (a))", "FORCE_NULL"),
            ("COPY t FROM '/tmp/d' WITH (FREEZE)", "FREEZE"),
            ("COPY t FROM '/tmp/d' WHERE a > 1", "WHERE"),
            ("COPY t FROM '/tmp/d' WITH (FREEZE true)", "FREEZE"),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = try_extract_copy_from(&parsed).expect_err(sql).to_string();
            assert!(
                err.contains("not supported") && err.contains(needle),
                "{sql}: {err}"
            );
        }
    }

    #[test]
    fn fail_closed_copy_from_arguments() {
        for (sql, needle) in [
            ("COPY t FROM '/tmp/d' WITH (HEADER MATCH)", "HEADER value"),
            (
                "COPY t FROM '/tmp/d' WITH (DELIMITER '::')",
                "single one-byte",
            ),
            (
                "COPY t FROM '/tmp/d' WITH (DELIMITER '')",
                "single one-byte",
            ),
            (
                "COPY t FROM '/tmp/d' WITH (DELIMITER 'é')",
                "single one-byte",
            ),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = try_extract_copy_from(&parsed).expect_err(sql).to_string();
            assert!(err.contains(needle), "{sql}: {err}");
        }
        for sql in [
            "COPY t FROM '/tmp/d' WITH (HEADER)",
            "COPY t FROM '/tmp/d' WITH (HEADER true, DELIMITER ',', NULL '')",
            "COPY t FROM '/tmp/d' WITH (HEADER off, FORMAT text)",
        ] {
            let parsed = crate::parse(sql).unwrap();
            assert!(try_extract_copy_from(&parsed).unwrap().is_some(), "{sql}");
        }
    }

    #[test]
    fn test_try_extract_copy_from_with_columns() {
        let parsed = crate::parse("COPY users (id, name) FROM '/tmp/data.tsv'").unwrap();
        let copy = try_extract_copy_from(&parsed).unwrap().unwrap();
        let cols = copy.columns.unwrap();
        assert_eq!(cols, vec!["id", "name"]);
    }

    #[test]
    fn test_create_sequence_cycle() {
        let translator = PostgreSQLTranslator::new();
        let sql = "CREATE SEQUENCE cyc_seq MINVALUE 1 MAXVALUE 3 CYCLE";
        let parse_result = crate::parse(sql).unwrap();
        let stmt = translator.translate(&parse_result).unwrap();
        match stmt {
            ast::Stmt::CreateSequence { cycle, .. } => {
                assert!(cycle, "CYCLE should be true");
            }
            other => panic!("Expected CreateSequence, got {other:?}"),
        }
    }

    #[test]
    fn test_recursive_cte_cycle_clause_rejected() {
        let translator = PostgreSQLTranslator::new();
        let sql = "WITH RECURSIVE walk(dst) AS (
            SELECT 1 UNION ALL SELECT w.dst + 1 FROM walk w WHERE w.dst < 3
        ) CYCLE dst SET is_cycle USING path
        SELECT * FROM walk";
        let parse_result = crate::parse(sql).unwrap();
        let err = translator.translate(&parse_result).unwrap_err();
        assert!(
            err.to_string().contains("CYCLE clause"),
            "expected CYCLE clause rejection, got: {err}"
        );
    }

    #[test]
    fn test_recursive_cte_search_clause_rejected() {
        let translator = PostgreSQLTranslator::new();
        let sql = "WITH RECURSIVE walk(dst) AS (
            SELECT 1 UNION ALL SELECT w.dst + 1 FROM walk w WHERE w.dst < 3
        ) SEARCH DEPTH FIRST BY dst SET ordercol
        SELECT * FROM walk";
        let parse_result = crate::parse(sql).unwrap();
        let err = translator.translate(&parse_result).unwrap_err();
        assert!(
            err.to_string().contains("SEARCH clause"),
            "expected SEARCH clause rejection, got: {err}"
        );
    }

    #[test]
    fn with_clause_kept_on_set_operations_and_values() {
        for sql in [
            "WITH c AS (SELECT 1 AS x) SELECT x FROM c UNION SELECT 2",
            "WITH c AS (SELECT 1 AS x) VALUES ((SELECT x FROM c))",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let ast::Stmt::Select(select) = PostgreSQLTranslator::new().translate(&parsed).unwrap()
            else {
                panic!("{sql}: expected SELECT");
            };
            assert!(select.with.is_some(), "{sql}: WITH clause was dropped");
        }
    }

    #[test]
    fn create_role_refuses_options_it_does_not_support() {
        for (sql, keyword) in [
            ("CREATE ROLE r LOGIN", "LOGIN"),
            ("CREATE ROLE r SUPERUSER", "SUPERUSER"),
            ("CREATE ROLE r CREATEDB", "CREATEDB"),
            ("CREATE ROLE r CREATEROLE", "CREATEROLE"),
            ("CREATE ROLE r REPLICATION", "REPLICATION"),
            ("CREATE ROLE r PASSWORD 'x'", "PASSWORD"),
            ("CREATE ROLE r CONNECTION LIMIT 1", "CONNECTION LIMIT"),
            ("CREATE ROLE r VALID UNTIL '2030-01-01'", "VALID UNTIL"),
            ("CREATE ROLE r IN ROLE other", "IN ROLE"),
            ("CREATE ROLE r BYPASSRLS LOGIN", "LOGIN"),
        ] {
            assert_not_supported(sql, &format!("CREATE ROLE option {keyword} "));
        }
    }

    #[test]
    fn create_role_accepts_nologin() {
        for sql in [
            "CREATE ROLE r NOLOGIN",
            "CREATE ROLE r WITH NOLOGIN",
            "CREATE ROLE r NOLOGIN BYPASSRLS",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = PostgreSQLTranslator::new()
                .translate_with_prereqs(&parsed)
                .unwrap();
            assert!(
                matches!(
                    &translated.cmd,
                    ast::Cmd::Stmt(ast::Stmt::CreateRole { role_name, .. }) if role_name == "r"
                ),
                "{sql}: {:?}",
                translated.cmd
            );
        }
    }

    #[test]
    fn drop_role_keeps_how_each_role_is_named() {
        let parsed = crate::parse("DROP ROLE IF EXISTS r, \"R\", CURRENT_USER, public").unwrap();
        let translated = PostgreSQLTranslator::new()
            .translate_with_prereqs(&parsed)
            .unwrap();

        let ast::Cmd::Stmt(ast::Stmt::DropRole { if_exists, roles }) = &translated.cmd else {
            panic!("DROP ROLE translated to {:?}", translated.cmd);
        };
        assert!(*if_exists);
        assert_eq!(
            roles,
            &vec![
                ast::Grantee::Role(ast::RoleSpec::Name("r".to_string())),
                ast::Grantee::Role(ast::RoleSpec::Name("R".to_string())),
                ast::Grantee::Role(ast::RoleSpec::CurrentRole),
                ast::Grantee::Public,
            ]
        );
    }

    #[test]
    fn create_role_reads_inherit() {
        for (sql, inherit) in [
            ("CREATE ROLE r", true),
            ("CREATE ROLE r INHERIT", true),
            ("CREATE ROLE r NOINHERIT", false),
            ("CREATE ROLE r WITH NOLOGIN NOINHERIT BYPASSRLS", false),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = PostgreSQLTranslator::new()
                .translate_with_prereqs(&parsed)
                .unwrap();
            assert!(
                matches!(
                    &translated.cmd,
                    ast::Cmd::Stmt(ast::Stmt::CreateRole { options, .. }) if options.inherit == inherit
                ),
                "{sql}: {:?}",
                translated.cmd
            );
        }
    }

    #[test]
    fn create_role_reads_bypassrls() {
        for (sql, bypassrls) in [
            ("CREATE ROLE r", false),
            ("CREATE ROLE r BYPASSRLS", true),
            ("CREATE ROLE r WITH BYPASSRLS", true),
            ("CREATE ROLE r NOBYPASSRLS", false),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = PostgreSQLTranslator::new()
                .translate_with_prereqs(&parsed)
                .unwrap();
            assert!(
                matches!(
                    &translated.cmd,
                    ast::Cmd::Stmt(ast::Stmt::CreateRole { options, .. }) if options.bypassrls == bypassrls
                ),
                "{sql}: {:?}",
                translated.cmd
            );
        }
    }

    fn assert_not_supported(sql: &str, needle: &str) {
        let parsed = crate::parse(sql).unwrap();
        let err = PostgreSQLTranslator::new()
            .translate_with_prereqs(&parsed)
            .expect_err(sql)
            .to_string();
        assert!(
            err.contains("not supported") && err.contains(needle),
            "{sql}: expected a not-supported error mentioning {needle:?}, got: {err}"
        );
    }

    #[test]
    fn a_quoted_information_schema_name_in_another_case_is_not_the_information_schema() {
        for sql in [
            "SELECT * FROM \"INFORMATION_SCHEMA\".tables",
            "SELECT * FROM information_schema.\"Tables\"",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = PostgreSQLTranslator::new()
                .translate_with_prereqs(&parsed)
                .unwrap();
            assert!(
                !format!("{translated:?}").contains("pg_information_schema_"),
                "{sql}: {translated:?}"
            );
        }
    }

    fn assert_translates(sql: &str) {
        let parsed = crate::parse(sql).unwrap();
        if let Err(err) = PostgreSQLTranslator::new().translate_with_prereqs(&parsed) {
            panic!("{sql}: {err}");
        }
    }

    #[test]
    fn fail_closed_deferrable_constraints() {
        for sql in [
            "CREATE TABLE c (pid int REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE c (pid int REFERENCES p(id) DEFERRABLE)",
            "CREATE TABLE c (pid int, FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE c (id int, UNIQUE (id) DEFERRABLE)",
            "CREATE TABLE c (pid int UNIQUE DEFERRABLE)",
        ] {
            assert_not_supported(sql, "DEFERRABLE");
        }
        assert_translates(
            "CREATE TABLE c (pid int REFERENCES p(id) NOT DEFERRABLE INITIALLY IMMEDIATE)",
        );
    }

    #[test]
    fn fail_closed_not_valid_constraints() {
        assert_not_supported(
            "CREATE TABLE c (pid int, FOREIGN KEY (pid) REFERENCES p(id) NOT VALID)",
            "NOT VALID",
        );
        assert_not_supported(
            "CREATE TABLE c (a int, CHECK (a > 0) NOT VALID)",
            "NOT VALID",
        );
    }

    #[test]
    fn fail_closed_no_inherit_constraints() {
        assert_not_supported(
            "CREATE TABLE c (a int CHECK (a > 0) NO INHERIT)",
            "NO INHERIT",
        );
        assert_not_supported(
            "CREATE TABLE c (a int, CHECK (a > 0) NO INHERIT)",
            "NO INHERIT",
        );
    }

    #[test]
    fn fail_closed_fk_match_type() {
        assert_not_supported(
            "CREATE TABLE c (a int, b int, FOREIGN KEY (a, b) REFERENCES p(x, y) MATCH FULL)",
            "MATCH FULL",
        );
        assert_not_supported(
            "CREATE TABLE c (a int REFERENCES p(x) MATCH FULL)",
            "MATCH FULL",
        );
        assert_translates("CREATE TABLE c (a int REFERENCES p(x) MATCH SIMPLE)");
    }

    #[test]
    fn fail_closed_fk_delete_set_columns() {
        assert_not_supported(
            "CREATE TABLE c (t int, a int, FOREIGN KEY (t, a) REFERENCES p(t, a) ON DELETE SET NULL (a))",
            "column list",
        );
        assert_translates(
            "CREATE TABLE c (t int, a int, FOREIGN KEY (t, a) REFERENCES p(t, a) ON DELETE SET NULL)",
        );
    }

    #[test]
    fn fail_closed_nulls_not_distinct_constraint() {
        assert_not_supported(
            "CREATE TABLE c (a int UNIQUE NULLS NOT DISTINCT)",
            "NULLS NOT DISTINCT",
        );
        assert_not_supported(
            "CREATE TABLE c (a int, UNIQUE NULLS NOT DISTINCT (a))",
            "NULLS NOT DISTINCT",
        );
    }

    #[test]
    fn fail_closed_constraint_index_clauses() {
        assert_not_supported(
            "CREATE TABLE c (a int, b int, UNIQUE (a) INCLUDE (b))",
            "INCLUDE",
        );
        assert_not_supported(
            "CREATE TABLE c (a int, PRIMARY KEY (a) WITH (fillfactor = 70))",
            "storage parameters",
        );
        assert_not_supported(
            "CREATE TABLE c (a int, UNIQUE (a) USING INDEX TABLESPACE ts)",
            "TABLESPACE",
        );
    }

    #[test]
    fn fail_closed_fk_other_database() {
        assert_not_supported(
            "CREATE TABLE c (a int REFERENCES db.other.p(id))",
            "another database",
        );
        assert_not_supported(
            "ALTER TABLE c ADD COLUMN a int REFERENCES db.other.p(id)",
            "another database",
        );
        assert_not_supported(
            "CREATE TABLE c (a int REFERENCES other.p(id))",
            "replaced by its mangled name",
        );
        assert_not_supported(
            "CREATE TABLE s.c (a int, FOREIGN KEY (a) REFERENCES p2.p(id))",
            "replaced by its mangled name",
        );
        assert_not_supported(
            "CREATE TABLE public.c (a int REFERENCES public.p(id))",
            "replaced by its mangled name",
        );
        assert_translates("CREATE TABLE s.c (a int REFERENCES __turso_ns1_p(id))");
    }

    #[test]
    fn fail_closed_create_table_column_constraint_kinds() {
        assert_translates("CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY)");
        assert_translates("CREATE TABLE t (id int GENERATED BY DEFAULT AS IDENTITY)");
        assert_translates("CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a * 2) STORED)");
        assert_translates("CREATE TABLE t (a int NULL)");
    }

    #[test]
    fn test_stored_generated_column_emits_generated_constraint() {
        let sql = "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a * 2) STORED)";
        let parsed = crate::parse(sql).unwrap();
        let result = PostgreSQLTranslator::new()
            .translate_with_prereqs(&parsed)
            .expect("translation must succeed");
        let output = result.cmd.to_string();
        assert!(
            output.contains("AS (a * 2) STORED"),
            "STORED generated column must keep its expression: {output}"
        );
    }

    #[test]
    fn test_identity_columns_emit_sequence_and_default() {
        let sql = "CREATE TABLE orders (id int GENERATED ALWAYS AS IDENTITY, name text)";
        let parsed = crate::parse(sql).unwrap();
        let result = PostgreSQLTranslator::new()
            .translate_with_prereqs(&parsed)
            .expect("translation must succeed");
        let output = format!(
            "{} {}",
            result
                .prereqs
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>()
                .join(" "),
            result.cmd
        );
        assert!(
            output.contains("nextval"),
            "IDENTITY column must emit a nextval() DEFAULT: {output}"
        );
        assert!(
            output.contains("orders_id_seq"),
            "IDENTITY column must create a sequence named orders_id_seq: {output}"
        );
    }

    #[test]
    fn fail_closed_alter_table_column_constraint_kinds() {
        assert_not_supported("ALTER TABLE t ADD COLUMN a int CHECK (a > 0)", "CHECK");
        assert_not_supported(
            "ALTER TABLE t ADD COLUMN a int REFERENCES p(id)",
            "REFERENCES",
        );
        assert_not_supported(
            "ALTER TABLE t ADD COLUMN a int GENERATED ALWAYS AS IDENTITY",
            "AS IDENTITY",
        );
        assert_not_supported("ALTER TABLE t ADD COLUMN v int UNIQUE", "UNIQUE");
        assert_not_supported("ALTER TABLE t ADD COLUMN v text PRIMARY KEY", "PRIMARY KEY");
        assert_translates("ALTER TABLE t ADD COLUMN a int NOT NULL DEFAULT 0");
    }

    #[test]
    fn fail_closed_create_table_elements() {
        assert_not_supported(
            "CREATE TABLE t (a int, EXCLUDE USING gist (a WITH =))",
            "EXCLUDE",
        );
        assert_not_supported("CREATE TABLE t (LIKE other)", "LIKE");
        assert_not_supported("CREATE TABLE t (a int, LIKE other INCLUDING ALL)", "LIKE");
    }

    #[test]
    fn fail_closed_temporary_table() {
        assert_not_supported("CREATE TEMP TABLE t (a int)", "TEMPORARY");
        assert_not_supported("CREATE TEMPORARY TABLE t (a int)", "TEMPORARY");
        assert_not_supported("CREATE UNLOGGED TABLE t (a int)", "UNLOGGED");
        assert_not_supported("CREATE UNLOGGED SEQUENCE s", "UNLOGGED");
    }

    #[test]
    fn fail_closed_inheritance_and_partitioning() {
        assert_not_supported("CREATE TABLE c (b int) INHERITS (p)", "INHERITS");
        assert_not_supported(
            "CREATE TABLE t (a int) PARTITION BY RANGE (a)",
            "partitioning",
        );
        assert_not_supported(
            "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (1) TO (10)",
            "partitioning",
        );
        assert_not_supported("CREATE TABLE t OF mytype", "OF type");
    }

    #[test]
    fn fail_closed_create_table_storage_clauses() {
        assert_not_supported(
            "CREATE TABLE t (a int) WITH (fillfactor = 70)",
            "storage parameters",
        );
        assert_not_supported("CREATE TABLE t (a int) TABLESPACE ts", "TABLESPACE");
        assert_not_supported("CREATE TABLE t (a int) USING columnar", "access method");
        assert_translates("CREATE TABLE t (a int) USING heap");
    }

    #[test]
    fn fail_closed_on_commit() {
        assert_not_supported("CREATE TEMP TABLE t (a int) ON COMMIT DROP", "TEMPORARY");
    }

    #[test]
    fn fail_closed_add_column_serial() {
        assert_not_supported(
            "ALTER TABLE t ADD COLUMN id serial",
            "serial in ALTER TABLE",
        );
        assert_not_supported(
            "ALTER TABLE t ALTER COLUMN id TYPE bigserial",
            "bigserial in ALTER TABLE",
        );
    }

    #[test]
    fn fail_closed_alter_table_multiple_subcommands() {
        assert_not_supported(
            "ALTER TABLE t ADD COLUMN a int, ADD COLUMN b int",
            "multiple subcommands",
        );
    }

    #[test]
    fn fail_closed_alter_table_if_exists_and_cascade() {
        assert_not_supported("ALTER TABLE IF EXISTS t ADD COLUMN a int", "IF EXISTS");
        assert_not_supported(
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS a int",
            "IF [NOT] EXISTS",
        );
        assert_not_supported("ALTER TABLE t DROP COLUMN IF EXISTS a", "IF [NOT] EXISTS");
        assert_not_supported("ALTER TABLE t DROP COLUMN a CASCADE", "CASCADE");
        assert_translates("ALTER TABLE t DROP COLUMN a RESTRICT");
    }

    #[test]
    fn fail_closed_alter_table_add_constraint() {
        assert_not_supported("ALTER TABLE t ADD PRIMARY KEY (a)", "PRIMARY KEY");
        assert_not_supported(
            "ALTER TABLE t ADD CONSTRAINT c EXCLUDE USING btree (a WITH =)",
            "EXCLUDE",
        );
        assert_not_supported("ALTER TABLE t ADD CONSTRAINT c NOT NULL a", "NOT NULL");
        assert_not_supported("ALTER TABLE t ADD CHECK (a > 0) NOT VALID", "NOT VALID");
        assert_not_supported(
            "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p (id) NOT VALID",
            "NOT VALID",
        );
        assert_not_supported(
            "ALTER TABLE t ADD CONSTRAINT c UNIQUE USING INDEX i",
            "USING INDEX",
        );
        assert_translates("ALTER TABLE ONLY t ADD CONSTRAINT c UNIQUE (a)");
        assert_translates("ALTER TABLE t ADD CHECK (a > 0)");
        assert_translates("ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p (id)");
    }

    #[test]
    fn alter_table_add_constraint_without_a_name_gets_the_postgresql_name() {
        let unused = |_: &str| NameUse::default();
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD UNIQUE (a, b)", unused),
            Ok("t_a_b_key".to_owned())
        );
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p", unused),
            Ok("t_a_fkey".to_owned())
        );
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CHECK (a > 0)", unused),
            Ok("t_a_check".to_owned())
        );
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CHECK (a > b)", unused),
            Ok("t_check".to_owned())
        );
        // The index of a UNIQUE constraint gets the name of the constraint, so
        // a UNIQUE constraint cannot use the name of a relation. A CHECK
        // constraint can use it.
        let relations = |name: &str| NameUse {
            relation: name == "t_a_key" || name == "t_a_check",
            ..NameUse::default()
        };
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD UNIQUE (a)", relations),
            Ok("t_a_key1".to_owned())
        );
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CHECK (a > 0)", relations),
            Ok("t_a_check".to_owned())
        );
        let constraints = |name: &str| NameUse {
            constraint: name == "t_a_check" || name == "t_a_check1",
            ..NameUse::default()
        };
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CHECK (a > 0)", constraints),
            Ok("t_a_check2".to_owned())
        );
    }

    #[test]
    fn alter_table_add_constraint_refuses_a_foreign_key_name_in_use() {
        let foreign_key = "ALTER TABLE t ADD CONSTRAINT x FOREIGN KEY (a) REFERENCES p";
        // A constraint of another table can have the name of a foreign key,
        // but a constraint of the table itself cannot.
        let other_table = |_: &str| NameUse {
            constraint: true,
            ..NameUse::default()
        };
        assert_eq!(
            name_of_added_constraint(foreign_key, other_table),
            Ok("x".to_owned())
        );
        let same_table = |_: &str| NameUse {
            relation: true,
            constraint: true,
            constraint_of_table: true,
        };
        assert_eq!(
            name_of_added_constraint(foreign_key, same_table),
            Err(format!(
                "{ERRCODE_DUPLICATE_OBJECT}: constraint \"x\" for relation \"t\" already exists"
            ))
        );
        // PostgreSQL checks the name of a UNIQUE or CHECK constraint after
        // its columns and expression, which the engine checks. So the
        // translator keeps that name, and the catalog checks it.
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CONSTRAINT x UNIQUE (a)", same_table),
            Ok("x".to_owned())
        );
        assert_eq!(
            name_of_added_constraint("ALTER TABLE t ADD CONSTRAINT x CHECK (a > 0)", same_table),
            Ok("x".to_owned())
        );
    }

    #[test]
    fn create_table_reports_the_names_that_it_chooses() {
        let sql = "CREATE TABLE s.t (a int REFERENCES p CHECK (a > 0), \
                   CONSTRAINT t_a_fkey1 FOREIGN KEY (a) REFERENCES p, CHECK (a < 9))";
        let parsed = crate::parse(sql).unwrap();
        // A constraint of the schema has the name t_a_fkey, and a constraint
        // of the statement has the name t_a_fkey1.
        let translated = PostgreSQLTranslator::new()
            .with_constraint_name_check(|schema, table, name| {
                assert_eq!((schema, table), (Some("s"), "t"));
                NameUse {
                    relation: name == "t_a_check",
                    constraint: name == "t_a_fkey",
                    constraint_of_table: false,
                }
            })
            .translate_with_prereqs(&parsed)
            .unwrap();
        let chosen: Vec<(&str, &str)> = translated
            .chosen_constraint_names
            .iter()
            .map(|(location, name)| (&sql[*location..*location + 5], name.as_str()))
            .collect();
        assert_eq!(
            chosen,
            [
                ("REFER", "t_a_fkey2"),
                ("CHECK", "t_a_check"),
                ("CHECK", "t_a_check1")
            ]
        );
    }

    /// Translates `sql`, an ALTER TABLE ADD CONSTRAINT statement, for a schema
    /// that uses each name as `name_use` says. Returns the name of the new
    /// constraint, or the SQLSTATE and the message of the error.
    fn name_of_added_constraint(
        sql: &str,
        name_use: impl Fn(&str) -> NameUse + 'static,
    ) -> Result<String, String> {
        let parsed = crate::parse(sql).unwrap();
        let translated = PostgreSQLTranslator::new()
            .with_constraint_name_check(move |_, _, name| name_use(name))
            .translate_with_prereqs(&parsed)
            .map_err(|err| match err {
                ParseError::Sqlstate {
                    sqlstate, message, ..
                } => format!("{sqlstate}: {message}"),
                other => panic!("{sql}: an error without a SQLSTATE: {other}"),
            })?;
        match translated.cmd {
            ast::Cmd::Stmt(ast::Stmt::AlterTable(ast::AlterTable {
                body: ast::AlterTableBody::AddConstraint(constraint),
                ..
            })) => Ok(constraint
                .name
                .expect("the translator names each constraint that it adds")
                .as_str()
                .to_owned()),
            other => panic!("{sql}: {other:?}"),
        }
    }

    #[test]
    fn fail_closed_alter_non_table() {
        assert_not_supported("ALTER VIEW v ALTER COLUMN a SET DEFAULT 1", "ALTER VIEW");
        assert_not_supported(
            "ALTER FOREIGN TABLE f ADD COLUMN a int",
            "ALTER FOREIGNTABLE",
        );
        assert_not_supported(
            "ALTER MATERIALIZED VIEW m ALTER COLUMN a SET STATISTICS 1",
            "ALTER MATVIEW",
        );
    }

    #[test]
    fn fail_closed_alter_column_type_using() {
        assert_not_supported(
            "ALTER TABLE t ALTER COLUMN a TYPE int USING a::int * 10",
            "USING",
        );
        assert_not_supported(
            "ALTER TABLE t ALTER COLUMN a TYPE bigint",
            "ALTER COLUMN ... TYPE",
        );
    }

    #[test]
    fn fail_closed_rename() {
        assert_not_supported(
            "ALTER VIEW v RENAME COLUMN a TO b",
            "ALTER VIEW ... RENAME COLUMN",
        );
        assert_not_supported("ALTER TABLE IF EXISTS t RENAME TO u", "IF EXISTS");
        assert_not_supported("ALTER TABLE IF EXISTS t RENAME COLUMN a TO b", "IF EXISTS");
        assert_translates("ALTER TABLE t RENAME COLUMN a TO b");
        assert_translates("ALTER TABLE t RENAME TO u");
    }

    #[test]
    fn fail_closed_transaction_options() {
        assert_translates("BEGIN READ ONLY");
        assert_translates("START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
        assert_not_supported("COMMIT AND CHAIN", "AND CHAIN");
        assert_not_supported("ROLLBACK AND CHAIN", "AND CHAIN");
        assert_translates("COMMIT AND NO CHAIN");
    }

    #[test]
    fn set_transaction_access_mode_detects_access_modes() {
        let set_rw = crate::parse("SET TRANSACTION READ WRITE").unwrap();
        let set_ro = crate::parse("SET TRANSACTION READ ONLY").unwrap();
        let set_iso_only = crate::parse("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").unwrap();
        let set_rw_with_iso =
            crate::parse("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ WRITE").unwrap();
        let begin_ro = crate::parse("BEGIN READ ONLY").unwrap();
        let commit = crate::parse("COMMIT").unwrap();
        let select = crate::parse("SELECT 1").unwrap();
        assert_eq!(set_transaction_access_mode(&set_rw), Some(false));
        assert_eq!(set_transaction_access_mode(&set_ro), Some(true));
        assert_eq!(set_transaction_access_mode(&set_iso_only), None);
        assert_eq!(set_transaction_access_mode(&set_rw_with_iso), Some(false));
        assert_eq!(set_transaction_access_mode(&begin_ro), None);
        assert_eq!(set_transaction_access_mode(&commit), None);
        assert_eq!(set_transaction_access_mode(&select), None);
    }

    #[test]
    fn set_transaction_access_mode_uses_last_access_mode_option() {
        // PostgreSQL applies the last access-mode option when multiple are given.
        let rw_then_ro = crate::parse("SET TRANSACTION READ WRITE, READ ONLY").unwrap();
        let ro_then_rw = crate::parse("SET TRANSACTION READ ONLY, READ WRITE").unwrap();
        assert_eq!(set_transaction_access_mode(&rw_then_ro), Some(true));
        assert_eq!(set_transaction_access_mode(&ro_then_rw), Some(false));
    }

    #[test]
    fn fail_closed_index_access_method() {
        assert_not_supported("CREATE INDEX i ON t USING gin (a)", "USING gin");
        assert_not_supported("CREATE INDEX i ON t USING hash (a)", "USING hash");
        assert_translates("CREATE INDEX i ON t USING btree (a)");
    }

    #[test]
    fn fail_closed_index_include() {
        assert_not_supported("CREATE INDEX i ON t (a) INCLUDE (b)", "INCLUDE");
    }

    #[test]
    fn fail_closed_index_nulls_not_distinct() {
        assert_not_supported(
            "CREATE UNIQUE INDEX i ON t (a) NULLS NOT DISTINCT",
            "NULLS NOT DISTINCT",
        );
    }

    #[test]
    fn fail_closed_index_storage_clauses() {
        assert_not_supported(
            "CREATE INDEX i ON t (a) WITH (fillfactor = 70)",
            "storage parameters",
        );
        assert_not_supported("CREATE INDEX i ON t (a) TABLESPACE ts", "TABLESPACE");
    }

    #[test]
    fn fail_closed_index_element_clauses() {
        assert_not_supported(
            "CREATE INDEX i ON t (a text_pattern_ops)",
            "an operator class in CREATE INDEX",
        );
        assert_translates("CREATE INDEX i ON t (a DESC NULLS LAST, (lower(b)))");
        assert_translates("CREATE INDEX i ON t (a COLLATE \"en_US\")");
    }

    #[test]
    fn fail_closed_drop_multiple_objects() {
        assert_not_supported("DROP TABLE a, b", "several objects");
        assert_not_supported("DROP INDEX IF EXISTS i1, i2", "several objects");
        assert_not_supported("DROP VIEW v1, v2", "several objects");
    }

    #[test]
    fn fail_closed_drop_cascade() {
        assert_not_supported("DROP TABLE t CASCADE", "CASCADE");
        assert_translates("DROP TABLE t RESTRICT");
    }

    #[test]
    fn fail_closed_drop_names() {
        assert_not_supported("DROP TABLE db.s.t", "cross-database");
        assert_translates("DROP TABLE public.t");
    }

    #[test]
    fn fail_closed_insert_several_all_default_rows() {
        assert_not_supported(
            "INSERT INTO t (a) VALUES (DEFAULT), (DEFAULT)",
            "several rows whose values are all DEFAULT",
        );
        assert_translates("INSERT INTO t (a) VALUES (DEFAULT)");
        assert_translates("INSERT INTO t (a, b) VALUES (DEFAULT, 1), (DEFAULT, 2)");
    }

    #[test]
    fn fail_closed_truncate() {
        assert_not_supported("TRUNCATE a, b", "several tables");
        assert_not_supported("TRUNCATE t RESTART IDENTITY", "RESTART IDENTITY");
        assert_not_supported("TRUNCATE t CASCADE", "CASCADE");
        assert_translates("TRUNCATE TABLE t CONTINUE IDENTITY RESTRICT");
    }

    #[test]
    fn create_view_is_not_supported() {
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "CREATE VIEW v (p) AS SELECT a FROM t",
            "CREATE OR REPLACE VIEW v AS SELECT 1",
            "CREATE TEMP VIEW v AS SELECT 1",
            "CREATE UNLOGGED VIEW v AS SELECT 1",
            "CREATE VIEW v WITH (security_barrier = true) AS SELECT 1",
            "CREATE VIEW v AS SELECT a FROM t WITH CHECK OPTION",
        ] {
            assert_not_supported(sql, "CREATE VIEW");
        }
    }

    #[test]
    fn fail_closed_into_clause() {
        assert_not_supported("CREATE TEMP TABLE t AS SELECT 1 AS a", "temporary table");
        assert_not_supported("SELECT 1 AS a INTO TEMP t", "temporary table");
        assert_not_supported(
            "CREATE TABLE t WITH (fillfactor = 70) AS SELECT 1 AS a",
            "storage parameters",
        );
        assert_not_supported(
            "CREATE TABLE t TABLESPACE ts AS SELECT 1 AS a",
            "TABLESPACE",
        );
        assert_not_supported(
            "CREATE MATERIALIZED VIEW m USING columnar AS SELECT 1 AS a",
            "CREATE MATERIALIZED VIEW",
        );
        assert_not_supported(
            "CREATE MATERIALIZED VIEW m TABLESPACE ts AS SELECT 1 AS a",
            "CREATE MATERIALIZED VIEW",
        );
        assert_not_supported("CREATE UNLOGGED TABLE t AS SELECT 1 AS a", "UNLOGGED");
        assert_not_supported(
            "CREATE UNLOGGED MATERIALIZED VIEW m AS SELECT 1 AS a",
            "CREATE MATERIALIZED VIEW",
        );
    }

    #[test]
    fn fail_closed_matview_with_no_data() {
        assert_not_supported(
            "CREATE MATERIALIZED VIEW m AS SELECT 1 AS a WITH NO DATA",
            "CREATE MATERIALIZED VIEW",
        );
        assert_translates("CREATE TABLE t AS SELECT 1 AS a WITH NO DATA");
    }

    #[test]
    fn fail_closed_insert_column_indirection() {
        assert_not_supported("INSERT INTO t (a[1]) VALUES (5)", "array element");
        assert_not_supported("INSERT INTO t (c.f) VALUES (5)", "array element");
    }

    #[test]
    fn fail_closed_update_set_indirection() {
        assert_not_supported("UPDATE t SET a[1] = 5", "array element");
        assert_not_supported("UPDATE t SET c.f = 5", "array element");
    }

    #[test]
    fn fail_closed_update_from_returning_star() {
        assert_not_supported(
            "UPDATE t SET a = u.a FROM u WHERE t.id = u.id RETURNING *",
            "RETURNING * on UPDATE ... FROM",
        );
        assert_translates("UPDATE t SET a = u.a FROM u WHERE t.id = u.id RETURNING t.*, a");
        assert_translates("UPDATE t SET a = 1 RETURNING *");
    }

    #[test]
    fn fail_closed_duplicate_target_columns() {
        for sql in [
            "INSERT INTO p (id, id) VALUES (7, 8)",
            "INSERT INTO p (id, ID) VALUES (7, 8)",
            "UPDATE p SET v = 1, v = 2",
            "INSERT INTO p VALUES (1) ON CONFLICT (id) DO UPDATE SET v = 1, v = 2",
        ] {
            let parsed = crate::parse(sql).unwrap();
            let err = PostgreSQLTranslator::new()
                .translate(&parsed)
                .expect_err(sql)
                .to_string();
            assert!(err.contains("specified more than once"), "{sql}: {err}");
        }
    }

    #[test]
    fn fail_closed_overriding() {
        assert_translates("INSERT INTO t OVERRIDING SYSTEM VALUE VALUES (1)");
        assert_not_supported(
            "INSERT INTO t OVERRIDING USER VALUE VALUES (1)",
            "OVERRIDING USER VALUE",
        );
    }

    #[test]
    fn fail_closed_delete_using() {
        assert_not_supported(
            "DELETE FROM t USING u WHERE t.id = u.id",
            "DELETE ... USING",
        );
    }

    #[test]
    fn fail_closed_insert_values_clauses() {
        assert_not_supported(
            "INSERT INTO t (VALUES (2), (1) ORDER BY 1 LIMIT 1)",
            "INSERT ... VALUES",
        );
        assert_translates("INSERT INTO t (WITH c AS (SELECT 1) VALUES (1))");
        assert_translates("WITH c AS (SELECT 1) INSERT INTO t VALUES (1)");
    }

    #[test]
    fn fail_closed_insert_defaults() {
        assert_eq!(
            translate_to_sql("INSERT INTO t VALUES (DEFAULT, 5)"),
            "INSERT INTO t VALUES (DEFAULT, 5)"
        );
        assert_eq!(
            translate_to_sql("INSERT INTO t DEFAULT VALUES"),
            "INSERT INTO t DEFAULT VALUES"
        );
        assert_not_supported(
            "INSERT INTO t DEFAULT VALUES ON CONFLICT DO NOTHING",
            "ON CONFLICT",
        );
        assert_not_supported(
            "INSERT INTO t (a) VALUES (DEFAULT) ON CONFLICT DO NOTHING",
            "ON CONFLICT",
        );
        assert_translates("INSERT INTO t (a, b) VALUES (DEFAULT, 5)");
        assert_translates("INSERT INTO t (a, b) VALUES (DEFAULT, 1), (5, 2)");
        assert_translates("INSERT INTO t (a) VALUES (DEFAULT)");
    }

    #[test]
    fn reject_insert_values_with_different_row_lengths() {
        let sql = "INSERT INTO t VALUES (1), (2, 3), (4)";
        let parsed = crate::parse(sql).unwrap();
        let err = PostgreSQLTranslator::new()
            .translate(&parsed)
            .expect_err(sql)
            .to_string();
        assert!(
            err.contains("VALUES lists must all be the same length"),
            "{err}"
        );
    }

    #[test]
    fn reject_insert_values_with_default_and_different_row_lengths() {
        let sql = "INSERT INTO t (a, b) VALUES (1, DEFAULT), (2)";
        let parsed = crate::parse(sql).unwrap();
        let err = PostgreSQLTranslator::new()
            .translate(&parsed)
            .expect_err(sql)
            .to_string();
        assert!(
            err.contains("VALUES lists must all be the same length"),
            "{err}"
        );
    }

    #[test]
    fn reject_select_values_with_different_row_lengths() {
        let sql = "VALUES (1), (2, 3), (4)";
        let parsed = crate::parse(sql).unwrap();
        let err = PostgreSQLTranslator::new()
            .translate(&parsed)
            .expect_err(sql)
            .to_string();
        assert!(
            err.contains("VALUES lists must all be the same length"),
            "{err}"
        );
    }

    fn translate_to_sql(sql: &str) -> String {
        let parsed = crate::parse(sql).unwrap();
        PostgreSQLTranslator::new()
            .translate(&parsed)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
            .to_string()
    }

    #[test]
    fn right_nested_set_operations_become_subquery_members() {
        assert_eq!(
            translate_to_sql("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3"),
            "SELECT 1 UNION SELECT * FROM (SELECT 2 INTERSECT SELECT 3)"
        );
        assert_eq!(
            translate_to_sql("SELECT 1 EXCEPT (SELECT 1 UNION SELECT 2)"),
            "SELECT 1 EXCEPT SELECT * FROM (SELECT 1 UNION SELECT 2)"
        );
        assert_eq!(
            translate_to_sql("SELECT 1 UNION SELECT 2 UNION ALL SELECT 3 EXCEPT SELECT 4"),
            "SELECT 1 UNION SELECT 2 UNION ALL SELECT 3 EXCEPT SELECT 4"
        );
        assert_eq!(
            translate_to_sql("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3"),
            "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3"
        );
        assert_not_supported(
            "SELECT 1 UNION (SELECT 1 EXCEPT ALL SELECT 1)",
            "EXCEPT ALL",
        );
        assert_translates("SELECT 1 UNION ((SELECT 2 EXCEPT SELECT 1) UNION SELECT 3)");
        assert_translates("SELECT 1 UNION (SELECT 2 UNION (SELECT 3 UNION ALL SELECT 3))");
    }

    #[test]
    fn fail_closed_intersect_except_all() {
        assert_not_supported("SELECT 1 INTERSECT ALL SELECT 1", "INTERSECT ALL");
        assert_not_supported("SELECT 1 EXCEPT ALL SELECT 1", "EXCEPT ALL");
    }

    #[test]
    fn set_operation_operands_with_own_clauses_become_subqueries() {
        assert_eq!(
            translate_to_sql(
                "(SELECT a FROM t ORDER BY a LIMIT 1) UNION ALL (SELECT a FROM u ORDER BY a LIMIT 1)"
            ),
            "SELECT * FROM (SELECT a FROM t ORDER BY a NULLS LAST LIMIT 1) UNION ALL SELECT * FROM (SELECT a FROM u ORDER BY a NULLS LAST LIMIT 1)"
        );
        assert_eq!(
            translate_to_sql("((SELECT 1 UNION SELECT 2) LIMIT 1) UNION SELECT 3"),
            "SELECT * FROM (SELECT 1 UNION SELECT 2 LIMIT 1) UNION SELECT 3"
        );
        assert_eq!(
            translate_to_sql("(WITH c AS (SELECT 1 AS x) SELECT x FROM c) UNION SELECT 2"),
            "SELECT * FROM (WITH c AS (SELECT 1 x) SELECT x FROM c) UNION SELECT 2"
        );
        assert_eq!(
            translate_to_sql("SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 LIMIT 2"),
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 NULLS LAST LIMIT 2"
        );
        assert_not_supported(
            "(SELECT 1, 2 LIMIT 1) UNION SELECT 3, 4",
            "without distinct column names",
        );
        assert_not_supported(
            "(SELECT a, a FROM t LIMIT 1) UNION SELECT 3, 4",
            "without distinct column names",
        );
        assert_not_supported(
            "(SELECT * FROM t, u LIMIT 1) UNION SELECT 1, 2",
            "without distinct column names",
        );
        assert_not_supported(
            "(WITH c AS (SELECT 1 AS a, 2 AS a) SELECT * FROM c LIMIT 1) UNION SELECT 3, 4",
            "without distinct column names",
        );
        assert_not_supported(
            "(SELECT b COLLATE \"C\", b FROM t LIMIT 1) UNION SELECT 'q', 'r'",
            "without distinct column names",
        );
        assert_translates("SELECT 1, 2 UNION (SELECT 3, 4 LIMIT 1)");
    }

    #[test]
    fn fail_closed_locking_clause() {
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR SHARE NOWAIT",
            "SELECT * FROM t ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
            "SELECT * FROM t FOR NO KEY UPDATE OF t",
            "(SELECT a FROM t FOR UPDATE) UNION SELECT 1",
            "SELECT * FROM (SELECT * FROM t FOR UPDATE) s",
        ] {
            assert_not_supported(sql, "FOR UPDATE");
        }
    }

    #[test]
    fn distinct_on_keeps_its_expressions() {
        let parsed = crate::parse("SELECT DISTINCT ON (a, b + 1) a, b FROM t").unwrap();
        let stmt = PostgreSQLTranslator::new().translate(&parsed).unwrap();
        assert_eq!(
            stmt.to_string(),
            "SELECT DISTINCT ON (a, b + 1) a, b FROM t"
        );
        assert_translates("SELECT DISTINCT ON (a) a FROM t UNION SELECT 1");
        assert_translates("SELECT DISTINCT ON (a) a FROM t ORDER BY a COLLATE \"C\"");
        assert_translates("SELECT DISTINCT ON (lower(a COLLATE \"C\")) a FROM t");
        assert_translates("SELECT DISTINCT a, b FROM t");
    }

    #[test]
    fn fail_closed_fetch_with_ties() {
        assert_not_supported(
            "SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES",
            "WITH TIES",
        );
        assert_not_supported(
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 FETCH FIRST 1 ROW WITH TIES",
            "WITH TIES",
        );
        assert_translates("SELECT * FROM t ORDER BY a FETCH FIRST 3 ROWS ONLY");
    }

    #[test]
    fn fail_closed_join_aliases() {
        assert_not_supported(
            "SELECT j.a FROM (a JOIN b ON a.id = b.id) AS j",
            "alias on a parenthesized JOIN",
        );
        assert_not_supported(
            "SELECT * FROM x JOIN (a JOIN b USING (id)) AS j ON x.id = j.id",
            "alias on a parenthesized JOIN",
        );
        assert_not_supported(
            "SELECT u.id FROM a JOIN b USING (id) AS u",
            "USING (...) AS alias",
        );
        assert_translates("SELECT * FROM a JOIN b USING (id)");
    }

    #[test]
    fn fail_closed_from_column_aliases() {
        assert_not_supported(
            "SELECT x.a FROM t AS x(a, b)",
            "column alias list on a table",
        );
        for sql in [
            "SELECT * FROM pg_options_to_table(ARRAY['a=1']) AS o(k, v)",
            "SELECT u.x FROM unnest(ARRAY[1, 2]) AS u(x)",
            "SELECT g.n FROM generate_series(1, 3) AS g(n)",
        ] {
            assert_translates(sql);
        }
        assert_translates("SELECT x.a FROM t AS x");
        assert_translates("SELECT s.p FROM (SELECT 1, 2) AS s(p, q)");
        assert_translates("SELECT g FROM generate_series(1, 3) AS g");
    }

    #[test]
    fn range_function_clauses() {
        assert_not_supported(
            "SELECT * FROM ROWS FROM (generate_series(1, 3), generate_series(1, 5))",
            "several functions",
        );
        for sql in [
            "SELECT * FROM generate_series(1, 3) WITH ORDINALITY AS ordinality",
            "SELECT * FROM unnest(ARRAY[1, 2]) WITH ORDINALITY AS u(x, o)",
            "SELECT * FROM ROWS FROM (f() AS (a int, b text))",
            "SELECT * FROM json_to_record('{}') AS r(a int)",
            "SELECT * FROM generate_series(1, 3)",
            "SELECT * FROM ROWS FROM (generate_series(1, 3))",
            "SELECT * FROM pg_catalog.unnest(ARRAY[1], ARRAY[2])",
        ] {
            assert_translates(sql);
        }
        assert_not_supported(
            "SELECT * FROM unnest(ARRAY[1], ARRAY[2])",
            "several arguments",
        );
    }

    #[test]
    fn a_function_keeps_the_schema_that_is_written() {
        // The call's name keeps the schema, also in FROM.
        for (sql, name) in [
            ("SELECT myschema.f(1)", "myschema.f"),
            ("SELECT pg_catalog.lower('A')", "pg_catalog.lower"),
            (
                "SELECT * FROM myschema.generate_series(1, 3)",
                "myschema.generate_series",
            ),
            (
                "SELECT * FROM pg_catalog.generate_series(1, 3)",
                "pg_catalog.generate_series",
            ),
        ] {
            let parsed = crate::parse(sql).unwrap();
            let translated = PostgreSQLTranslator::new().translate(&parsed).unwrap();
            assert!(
                format!("{translated:?}").contains(&format!("value: \"{name}\"")),
                "{sql}: {translated:?}"
            );
        }
        assert_eq!(split_function_name("myschema.f"), (Some("myschema"), "f"));
        assert_eq!(split_function_name("f"), (None, "f"));
        assert_not_supported("SELECT db.myschema.f(1)", "cross-database");
    }

    #[test]
    fn fail_closed_variadic() {
        assert_not_supported("SELECT concat(VARIADIC ARRAY['a', 'b'])", "VARIADIC");
    }

    #[test]
    fn fail_closed_from_function_call_clauses() {
        assert_not_supported("SELECT * FROM f(VARIADIC ARRAY[1])", "function in FROM");
        assert_not_supported(
            "SELECT * FROM generate_series(DISTINCT 1, 3)",
            "function in FROM",
        );
    }

    #[test]
    fn fail_closed_column_references() {
        // `t.*` as a function argument or an operand is the whole row of t.
        assert_translates("SELECT to_json(t.*), count(t.*), t.* IS NULL FROM t");
        assert_translates("SELECT to_json(g), to_json(h.*) FROM generate_series(1, 2) g, t h");
        assert_not_supported(
            "SELECT row_to_json(s.t.*) FROM s.t",
            "schema.table.* in an expression",
        );
        assert_not_supported("SELECT db.s.t.a FROM s.t", "cross-database");
        assert_translates("SELECT s.t.a, t.a, a FROM s.t");
    }

    #[test]
    fn fail_closed_schema_qualified_table_star() {
        assert_not_supported("SELECT public.t.* FROM public.t", "schema.table.*");
        assert_translates("SELECT t.*, * FROM t");
    }

    #[test]
    fn fail_closed_on_conflict_on_constraint() {
        assert_not_supported(
            "INSERT INTO t VALUES (1) ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING",
            "ON CONSTRAINT",
        );
    }

    #[test]
    fn fail_closed_on_conflict_targets() {
        assert_not_supported(
            "INSERT INTO t VALUES ('a') ON CONFLICT ((lower(a))) DO NOTHING",
            "an expression in an ON CONFLICT target",
        );
        assert_not_supported(
            "INSERT INTO t VALUES ('a') ON CONFLICT (a text_pattern_ops) DO NOTHING",
            "an operator class in an ON CONFLICT target",
        );
        assert_translates("INSERT INTO t VALUES ('a') ON CONFLICT (a) WHERE a > 'a' DO NOTHING");
        assert_not_supported(
            "INSERT INTO t VALUES ('a') ON CONFLICT (a COLLATE \"en_US\") DO NOTHING",
            "a COLLATE in an ON CONFLICT target",
        );
    }

    #[test]
    fn fail_closed_on_conflict_set_indirection() {
        assert_not_supported(
            "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a[1] = 5",
            "array element",
        );
        assert_translates("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = excluded.a");
    }

    #[test]
    fn fail_closed_create_sequence_options() {
        assert_not_supported("CREATE TEMP SEQUENCE s", "TEMPORARY SEQUENCE");
        assert_not_supported("CREATE SEQUENCE s OWNED BY t.id", "OWNED BY");
        assert_not_supported(
            "CREATE SEQUENCE s MAXVALUE 99999999999999999999",
            "MAXVALUE value",
        );
        assert_not_supported("CREATE SEQUENCE s CACHE 10", "CACHE 10");
        assert_not_supported("CREATE SEQUENCE s CACHE 9999999999", "CACHE 9999999999");
        assert_not_supported("CREATE SEQUENCE s CACHE 1.5", "CACHE value");
        assert_translates("CREATE SEQUENCE s OWNED BY NONE NO MINVALUE NO MAXVALUE CACHE 1");

        let parsed = crate::parse("CREATE SEQUENCE s AS integer START WITH 1").unwrap();
        let stmt = PostgreSQLTranslator::new().translate(&parsed).unwrap();
        let ast::Stmt::CreateSequence {
            max_value,
            min_value,
            ..
        } = stmt
        else {
            panic!("expected CREATE SEQUENCE, got {stmt:?}");
        };
        assert_eq!(max_value, Some(i32::MAX as i64));
        assert_eq!(min_value, None);
        let parsed = crate::parse("CREATE SEQUENCE s AS smallint INCREMENT BY -1").unwrap();
        let stmt = PostgreSQLTranslator::new().translate(&parsed).unwrap();
        let ast::Stmt::CreateSequence {
            max_value,
            min_value,
            ..
        } = stmt
        else {
            panic!("expected CREATE SEQUENCE, got {stmt:?}");
        };
        assert_eq!(min_value, Some(i16::MIN as i64));
        assert_eq!(max_value, None);
    }

    #[test]
    fn fail_closed_cross_database_references() {
        assert_not_supported("SELECT * FROM otherdb.public.t", "cross-database");
        assert_not_supported("INSERT INTO otherdb.public.t VALUES (1)", "cross-database");
        assert_not_supported("CREATE TABLE otherdb.public.t (a int)", "cross-database");
        assert_not_supported("CREATE INDEX i ON otherdb.public.t (a)", "cross-database");
    }

    #[test]
    fn fail_closed_transaction_isolation_levels() {
        for (sql, needle) in [
            (
                "BEGIN ISOLATION LEVEL SERIALIZABLE",
                "ISOLATION LEVEL SERIALIZABLE",
            ),
            (
                "BEGIN ISOLATION LEVEL READ COMMITTED",
                "ISOLATION LEVEL READ COMMITTED",
            ),
            (
                "START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
                "ISOLATION LEVEL READ UNCOMMITTED",
            ),
            ("START TRANSACTION DEFERRABLE", "DEFERRABLE"),
        ] {
            assert_not_supported(sql, needle);
        }
        assert_translates("BEGIN ISOLATION LEVEL REPEATABLE READ, READ WRITE, NOT DEFERRABLE");
        assert_translates("BEGIN");
    }

    #[test]
    fn fail_closed_set_transaction_options() {
        for (sql, needle) in [
            (
                "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                "SERIALIZABLE",
            ),
            (
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
                "READ COMMITTED",
            ),
            ("SET TRANSACTION DEFERRABLE", "DEFERRABLE"),
        ] {
            let err = check_set_transaction(&crate::parse(sql).unwrap())
                .expect_err(sql)
                .to_string();
            assert!(
                err.contains("not supported") && err.contains(needle),
                "{sql}: {err}"
            );
        }
        for sql in [
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            "SET TRANSACTION READ WRITE, NOT DEFERRABLE",
        ] {
            assert!(
                check_set_transaction(&crate::parse(sql).unwrap()).unwrap(),
                "{sql}"
            );
        }
        assert!(
            !check_set_transaction(&crate::parse("SET search_path TO public").unwrap()).unwrap()
        );
    }

    #[test]
    fn grant_names_its_privileges_tables_and_roles() {
        let grant = |sql: &str| try_extract_grant(&crate::parse(sql).unwrap());

        assert_eq!(
            grant(
                "GRANT SELECT ON t, app.\"Docs\" TO alice, \"Bob\", PUBLIC, CURRENT_USER, SESSION_USER"
            )
            .unwrap(),
            Some(PgGrantStmt {
                revoke: false,
                privileges: vec![ast::Privilege::Select.into()],
                on_sequences: false,
                tables: PgGrantTables::Named(vec![
                    ast::QualifiedName::single(exact_name("t")),
                    ast::QualifiedName::fullname(exact_name("app"), exact_name("Docs")),
                ]),
                roles: vec![
                    PgGrantee::Role("alice".to_string()),
                    PgGrantee::Role("Bob".to_string()),
                    PgGrantee::Public,
                    PgGrantee::CurrentRole,
                    PgGrantee::SessionUser,
                ],
            })
        );
        assert_eq!(
            grant("GRANT SELECT ON ALL TABLES IN SCHEMA public, app TO anon").unwrap(),
            Some(PgGrantStmt {
                revoke: false,
                privileges: vec![ast::Privilege::Select.into()],
                on_sequences: false,
                tables: PgGrantTables::AllInSchemas(vec!["public".to_string(), "app".to_string()]),
                roles: vec![PgGrantee::Role("anon".to_string())],
            })
        );
        assert_eq!(grant("SELECT 1").unwrap(), None);
        let privileges = |sql: &str| -> Vec<ast::Privilege> {
            grant(sql)
                .unwrap()
                .unwrap()
                .privileges
                .into_iter()
                .map(|privilege| {
                    assert!(privilege.columns.is_empty());
                    privilege.privilege
                })
                .collect()
        };
        assert_eq!(
            privileges("GRANT INSERT, update, DELETE, TRUNCATE ON t TO alice"),
            vec![
                ast::Privilege::Insert,
                ast::Privilege::Update,
                ast::Privilege::Delete,
                ast::Privilege::Truncate,
            ]
        );
        assert_eq!(
            privileges("GRANT REFERENCES, TRIGGER, MAINTAIN ON t TO alice"),
            vec![
                ast::Privilege::References,
                ast::Privilege::Trigger,
                ast::Privilege::Maintain,
            ]
        );
        for sql in [
            "GRANT ALL ON t TO alice",
            "GRANT ALL PRIVILEGES ON TABLE t TO alice",
        ] {
            assert_eq!(privileges(sql), vec![ast::Privilege::All], "{sql}");
        }
        let on_sequences = |sql: &str| grant(sql).unwrap().unwrap().on_sequences;
        assert!(!on_sequences("GRANT SELECT ON t TO alice"));
        assert_eq!(
            privileges("GRANT USAGE ON s TO alice"),
            vec![ast::Privilege::Usage]
        );
        assert!(on_sequences(
            "GRANT USAGE, SELECT, UPDATE ON SEQUENCE s TO alice"
        ));
        assert!(on_sequences(
            "GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO alice"
        ));
        assert_eq!(
            privileges("GRANT USAGE, SELECT, UPDATE ON SEQUENCE s TO alice"),
            vec![
                ast::Privilege::Usage,
                ast::Privilege::Select,
                ast::Privilege::Update,
            ]
        );
    }

    #[test]
    fn revoke_names_its_privileges_tables_and_roles() {
        let revoke = |sql: &str| try_extract_grant(&crate::parse(sql).unwrap()).unwrap();

        assert_eq!(
            revoke(
                "REVOKE SELECT, INSERT ON TABLE t, app.\"Docs\" FROM alice, PUBLIC, CURRENT_ROLE, SESSION_USER"
            ),
            Some(PgGrantStmt {
                revoke: true,
                privileges: vec![ast::Privilege::Select.into(), ast::Privilege::Insert.into()],
                on_sequences: false,
                tables: PgGrantTables::Named(vec![
                    ast::QualifiedName::single(exact_name("t")),
                    ast::QualifiedName::fullname(exact_name("app"), exact_name("Docs")),
                ]),
                roles: vec![
                    PgGrantee::Role("alice".to_string()),
                    PgGrantee::Public,
                    PgGrantee::CurrentRole,
                    PgGrantee::SessionUser,
                ],
            })
        );
        assert_eq!(
            revoke("REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM anon"),
            Some(PgGrantStmt {
                revoke: true,
                privileges: vec![ast::Privilege::All.into()],
                on_sequences: true,
                tables: PgGrantTables::AllInSchemas(vec!["public".to_string()]),
                roles: vec![PgGrantee::Role("anon".to_string())],
            })
        );
        for sql in [
            "REVOKE SELECT ON t FROM alice RESTRICT",
            "REVOKE SELECT ON t FROM alice CASCADE",
        ] {
            assert_eq!(
                revoke(sql),
                revoke("REVOKE SELECT ON t FROM alice"),
                "{sql}"
            );
        }
    }

    #[test]
    fn grant_on_schemas_names_its_privileges_and_schemas() {
        let grant = |sql: &str| try_extract_grant(&crate::parse(sql).unwrap()).unwrap();

        assert_eq!(
            grant("GRANT USAGE, CREATE ON SCHEMA auth, \"App\" TO PUBLIC, alice"),
            Some(PgGrantStmt {
                revoke: false,
                privileges: vec![ast::Privilege::Usage.into(), ast::Privilege::Create.into()],
                on_sequences: false,
                tables: PgGrantTables::Schemas(vec!["auth".to_string(), "App".to_string()]),
                roles: vec![PgGrantee::Public, PgGrantee::Role("alice".to_string())],
            })
        );
        assert_eq!(
            grant("REVOKE ALL PRIVILEGES ON SCHEMA auth FROM alice CASCADE"),
            Some(PgGrantStmt {
                revoke: true,
                privileges: vec![ast::Privilege::All.into()],
                on_sequences: false,
                tables: PgGrantTables::Schemas(vec!["auth".to_string()]),
                roles: vec![PgGrantee::Role("alice".to_string())],
            })
        );
    }

    #[test]
    fn grant_select_names_catalog_tables_as_other_statements_do() {
        let grant = |sql: &str| try_extract_grant(&crate::parse(sql).unwrap()).unwrap();
        let names = |sql: &str| match grant(sql).unwrap().tables {
            PgGrantTables::Named(tables) => tables
                .into_iter()
                .map(|table| table.to_string())
                .collect::<Vec<_>>(),
            PgGrantTables::AllInSchemas(_) | PgGrantTables::Schemas(_) => {
                unreachable!("tables are named")
            }
        };

        assert_eq!(
            names(
                "GRANT SELECT ON pg_class, pg_catalog.pg_roles, information_schema.schemata TO r"
            ),
            vec![
                "pg_class",
                "main.pg_roles",
                "main.pg_information_schema_schemata"
            ]
        );
    }

    #[test]
    fn grant_names_its_column_privileges() {
        let grant = |sql: &str| {
            try_extract_grant(&crate::parse(sql).unwrap())
                .unwrap()
                .unwrap()
        };
        let on_columns = |privilege, columns: &[&str]| ast::AccessPrivilege {
            privilege,
            columns: columns.iter().map(|column| exact_name(*column)).collect(),
        };

        let mixed = grant("GRANT SELECT (a, \"B\"), INSERT, UPDATE (c) ON t TO alice");
        assert!(!mixed.revoke);
        assert_eq!(
            mixed.privileges,
            vec![
                on_columns(ast::Privilege::Select, &["a", "B"]),
                ast::Privilege::Insert.into(),
                on_columns(ast::Privilege::Update, &["c"]),
            ]
        );

        let all = grant("REVOKE ALL (a) ON t FROM alice");
        assert!(all.revoke);
        assert_eq!(
            all.privileges,
            vec![on_columns(ast::Privilege::All, &["a"])]
        );

        // The frontend refuses a privilege that a column cannot have.
        assert_eq!(
            grant("GRANT DELETE (a) ON t TO alice").privileges,
            vec![on_columns(ast::Privilege::Delete, &["a"])]
        );
    }

    #[test]
    fn grant_other_than_on_tables_columns_and_schemas_is_not_supported() {
        for (sql, message) in [
            (
                "GRANT SELECT (a) ON SEQUENCE s TO alice",
                "column privileges are only valid for relations",
            ),
            (
                "GRANT SELECT (a) ON ALL SEQUENCES IN SCHEMA public TO alice",
                "column privileges are only valid for relations",
            ),
            (
                "GRANT INSERT ON SEQUENCE s TO alice",
                "invalid privilege type INSERT for sequence",
            ),
            (
                "GRANT EXECUTE ON FUNCTION f() TO alice",
                "GRANT on objects other than tables, sequences and schemas is not supported",
            ),
            (
                "GRANT SELECT ON SCHEMA public TO alice",
                "invalid privilege type SELECT for schema",
            ),
            (
                "GRANT TEMPORARY ON SCHEMA public TO alice",
                "invalid privilege type TEMP for schema",
            ),
            (
                "GRANT USAGE (a) ON SCHEMA public TO alice",
                "column privileges are only valid for relations",
            ),
            (
                "GRANT USAGE ON SCHEMA public TO alice WITH GRANT OPTION",
                "GRANT ... WITH GRANT OPTION is not supported",
            ),
            (
                "GRANT SELECT ON t TO alice WITH GRANT OPTION",
                "GRANT ... WITH GRANT OPTION is not supported",
            ),
            (
                "GRANT SELECT ON t TO alice GRANTED BY postgres",
                "GRANT ... GRANTED BY is not supported",
            ),
            (
                "GRANT SELECT ON otherdb.public.t TO alice",
                "a cross-database reference is not supported",
            ),
            (
                "REVOKE GRANT OPTION FOR SELECT ON t FROM alice",
                "REVOKE GRANT OPTION FOR is not supported",
            ),
            (
                "REVOKE SELECT ON t FROM alice GRANTED BY postgres",
                "REVOKE ... GRANTED BY is not supported",
            ),
            (
                "REVOKE EXECUTE ON FUNCTION f() FROM alice",
                "REVOKE on objects other than tables, sequences and schemas is not supported",
            ),
            (
                "REVOKE GRANT OPTION FOR USAGE ON SCHEMA public FROM alice",
                "REVOKE GRANT OPTION FOR is not supported",
            ),
            (
                "REVOKE INSERT ON SEQUENCE s FROM alice",
                "invalid privilege type INSERT for sequence",
            ),
        ] {
            let error = try_extract_grant(&crate::parse(sql).unwrap()).unwrap_err();
            assert_eq!(error.to_string(), message, "{sql}");
        }
    }

    #[test]
    fn grant_and_revoke_of_roles_name_the_roles_and_the_grantees() {
        let role = |name: &str| ast::Grantee::Role(ast::RoleSpec::Name(name.to_string()));
        for (sql, revoke, roles, grantees) in [
            (
                "GRANT admins TO alice",
                false,
                vec!["admins"],
                vec![role("alice")],
            ),
            (
                "GRANT admins, \"Readers\" TO alice, CURRENT_USER, SESSION_USER, PUBLIC",
                false,
                vec!["admins", "Readers"],
                vec![
                    role("alice"),
                    ast::Grantee::Role(ast::RoleSpec::CurrentRole),
                    ast::Grantee::Role(ast::RoleSpec::SessionUser),
                    ast::Grantee::Public,
                ],
            ),
            (
                "REVOKE admins FROM alice",
                true,
                vec!["admins"],
                vec![role("alice")],
            ),
            (
                "REVOKE admins FROM alice RESTRICT",
                true,
                vec!["admins"],
                vec![role("alice")],
            ),
        ] {
            let parsed = crate::parse(sql).unwrap();
            assert_eq!(try_extract_grant(&parsed).unwrap(), None, "{sql}");
            let translated = PostgreSQLTranslator::new().translate(&parsed).unwrap();
            assert_eq!(
                translated,
                ast::Stmt::Grant(ast::Grant {
                    revoke,
                    objects: ast::GrantObjects::Roles(
                        roles.into_iter().map(str::to_string).collect()
                    ),
                    grantees,
                }),
                "{sql}"
            );
        }
    }

    #[test]
    fn grant_and_revoke_of_roles_refuse_options() {
        for (sql, message) in [
            (
                "GRANT admins TO alice WITH ADMIN OPTION",
                "GRANT ... WITH ADMIN OPTION is not supported",
            ),
            (
                "GRANT admins TO alice WITH ADMIN TRUE",
                "GRANT ... WITH ADMIN OPTION is not supported",
            ),
            (
                "GRANT admins TO alice WITH INHERIT FALSE",
                "GRANT ... WITH INHERIT is not supported",
            ),
            (
                "GRANT admins TO alice WITH SET TRUE",
                "GRANT ... WITH SET is not supported",
            ),
            (
                "GRANT admins TO alice GRANTED BY postgres",
                "GRANT ... GRANTED BY is not supported",
            ),
            (
                "REVOKE ADMIN OPTION FOR admins FROM alice",
                "REVOKE ADMIN OPTION FOR is not supported",
            ),
            (
                "REVOKE INHERIT OPTION FOR admins FROM alice",
                "REVOKE INHERIT OPTION FOR is not supported",
            ),
            (
                "REVOKE admins FROM alice GRANTED BY postgres",
                "REVOKE ... GRANTED BY is not supported",
            ),
            (
                "REVOKE admins FROM alice CASCADE",
                "REVOKE of role membership with CASCADE is not supported",
            ),
        ] {
            match PostgreSQLTranslator::new().translate(&crate::parse(sql).unwrap()) {
                Err(ParseError::Sqlstate {
                    sqlstate,
                    message: got,
                    ..
                }) => {
                    assert_eq!(sqlstate, ERRCODE_FEATURE_NOT_SUPPORTED, "{sql}");
                    assert_eq!(got, message, "{sql}");
                }
                other => panic!("{sql}: {other:?}"),
            }
        }
    }

    #[test]
    fn grant_of_a_role_with_columns_fails() {
        match PostgreSQLTranslator::new()
            .translate(&crate::parse("GRANT admins (x) TO alice").unwrap())
        {
            Err(ParseError::Sqlstate {
                sqlstate, message, ..
            }) => {
                assert_eq!(sqlstate, ERRCODE_INVALID_GRANT_OPERATION);
                assert_eq!(
                    message,
                    "column names cannot be included in GRANT/REVOKE ROLE"
                );
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn create_trigger_is_refused() {
        for sql in [
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE TRIGGER tr AFTER UPDATE OF a ON t FOR EACH ROW WHEN (new.a > 0) EXECUTE FUNCTION s.f('b', '1')",
            "CREATE OR REPLACE TRIGGER tr BEFORE DELETE ON t FOR EACH STATEMENT EXECUTE FUNCTION f()",
        ] {
            let result = PostgreSQLTranslator::new().translate(&crate::parse(sql).unwrap());
            assert!(
                matches!(
                    result,
                    Err(ParseError::Sqlstate {
                        sqlstate: ERRCODE_FEATURE_NOT_SUPPORTED,
                        ..
                    })
                ),
                "{sql}: {result:?}"
            );
        }
    }

    #[test]
    fn function_name_with_a_schema_splits_into_the_schema_and_the_function() {
        let parsed = crate::parse("SELECT auth.uid()").unwrap();
        let translated = PostgreSQLTranslator::new().translate(&parsed).unwrap();
        assert!(translated.to_string().contains("auth.uid"), "{translated}");
        assert_eq!(
            split_function_name(&qualified_function_name("auth", "uid")),
            (Some("auth"), "uid")
        );
        assert_eq!(split_function_name("lower"), (None, "lower"));
    }
}
