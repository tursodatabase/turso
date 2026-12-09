use turso_core::security::permission::{Action, Object, PermissionDenied, Reason};
use turso_core::{
    ConstraintKind, ConstraintViolation, DialectError, ForeignKeyViolation, LimboError, Value,
};
use turso_pg_catalog::errcodes::*;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone)]
pub struct Error(Box<ErrorData>);

#[derive(Debug, Clone)]
struct ErrorData {
    report: ErrorReport,
    source: LimboError,
}

impl Error {
    pub fn core_error(&self) -> &LimboError {
        &self.0.source
    }

    pub(crate) fn into_core_error(self) -> LimboError {
        self.0.source
    }
}

impl std::ops::Deref for Error {
    type Target = ErrorReport;

    fn deref(&self) -> &Self::Target {
        &self.0.report
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0.source)
    }
}

impl From<LimboError> for Error {
    fn from(source: LimboError) -> Self {
        Self(Box::new(ErrorData {
            report: ErrorReport::from(&source),
            source,
        }))
    }
}

/// An engine error with the message `message`, which reports SQLSTATE
/// `sqlstate` to the client, with the DETAIL `detail` if there is one. Use
/// it for errors that the PostgreSQL frontend raises itself, also in the
/// PostgreSQL functions that the engine runs.
pub fn sqlstate_error(
    sqlstate: &'static str,
    message: impl Into<String>,
    detail: Option<String>,
) -> LimboError {
    LimboError::Dialect(Box::new(DialectError {
        code: sqlstate,
        message: message.into(),
        detail,
        hint: None,
    }))
}

/// PostgreSQL's `feature_not_supported` error, reading "`what` is not
/// supported".
pub(crate) fn not_supported(what: impl std::fmt::Display) -> LimboError {
    sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("{what} is not supported"),
        None,
    )
}

/// The error of a division by zero, which PostgreSQL raises with SQLSTATE 22012.
pub(crate) fn division_by_zero() -> LimboError {
    sqlstate_error(ERRCODE_DIVISION_BY_ZERO, "division by zero", None)
}

/// Like `sqlstate_error`, with the HINT `hint`: how to get the same result in
/// a way that tursopg supports.
pub(crate) fn sqlstate_error_with_hint(
    sqlstate: &'static str,
    message: impl Into<String>,
    hint: impl Into<String>,
) -> LimboError {
    LimboError::Dialect(Box::new(DialectError {
        code: sqlstate,
        message: message.into(),
        detail: None,
        hint: Some(hint.into()),
    }))
}

const DROP_CASCADE_HINT: &str = "Use DROP ... CASCADE to drop the dependent objects too.";

/// The error of a DROP of several objects that `error` refused because other
/// objects depend on one of them. PostgreSQL does not say which one.
pub(crate) fn several_dropped_objects_have_dependents(error: LimboError) -> LimboError {
    let LimboError::DependentObjects(refusal) = error else {
        return error;
    };
    LimboError::Dialect(Box::new(DialectError {
        code: ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
        message: "cannot drop desired object(s) because other objects depend on them".into(),
        detail: Some(refusal.dependents.join("\n")),
        hint: Some(DROP_CASCADE_HINT.into()),
    }))
}

/// The error of a DROP that names a relation of another kind than the one
/// it drops, with the DROP statement that removes that kind.
pub(crate) fn wrong_relation_kind(name: &str, expected_kind: &str, kind: &str) -> LimboError {
    LimboError::Dialect(Box::new(DialectError {
        code: ERRCODE_WRONG_OBJECT_TYPE,
        message: format!("\"{name}\" is not a {expected_kind}"),
        detail: None,
        hint: Some(format!(
            "Use DROP {} to remove a {kind}.",
            kind.to_uppercase()
        )),
    }))
}

/// The engine error for SQL that `turso_pg_parser` refuses, which keeps the
/// SQLSTATE and the HINT that the parser gave it.
pub fn sql_parse_error(error: turso_pg_parser::ParseError) -> LimboError {
    match error {
        turso_pg_parser::ParseError::Sqlstate {
            sqlstate,
            message,
            hint,
        } => LimboError::Dialect(Box::new(DialectError {
            code: sqlstate,
            message,
            detail: None,
            hint,
        })),
        other => LimboError::ParseError(other.to_string()),
    }
}

/// The error PostgreSQL returns for every statement in an aborted
/// transaction block, until COMMIT, ROLLBACK, or ROLLBACK TO SAVEPOINT
/// ends it.
pub(crate) fn in_failed_sql_transaction_error() -> LimboError {
    sqlstate_error(
        turso_pg_catalog::errcodes::ERRCODE_IN_FAILED_SQL_TRANSACTION,
        "current transaction is aborted, commands ignored until end of transaction block",
        None,
    )
}

#[derive(Debug, Clone)]
pub struct ErrorReport {
    pub sqlstate: &'static str,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub table_name: Option<String>,
    pub constraint_name: Option<String>,
    pub column_name: Option<String>,
}

impl From<&LimboError> for ErrorReport {
    fn from(error: &LimboError) -> Self {
        let mut report = Self {
            sqlstate: sqlstate(error),
            message: error.to_string(),
            detail: None,
            hint: None,
            table_name: None,
            constraint_name: None,
            column_name: None,
        };
        if let LimboError::ConstraintViolation(violation) = error {
            if let Some(table) = &violation.table_name {
                // Core names the table as it is stored; the user knows it by
                // its bare name.
                let table = turso_core::namespace::demangle_name(true, table).1;

                if let Some(ForeignKeyViolation::ReferencedParent {
                    child_table,
                    child_columns,
                    restrict,
                }) = &violation.foreign_key
                {
                    report.report_referenced_parent(
                        violation,
                        table,
                        child_table,
                        child_columns,
                        *restrict,
                    );
                } else {
                    report.table_name = Some(table.to_string());
                    report.constraint_name = constraint_name(violation, table);

                    if violation.kind == ConstraintKind::NotNull {
                        report.column_name = violation.column_names.first().cloned();
                    }

                    report.message = constraint_message(violation, &report);
                    report.detail = constraint_detail(violation);
                }
            }
        }
        if let LimboError::DependentObjects(refusal) = error {
            report.message = format!(
                "cannot drop {} because other objects depend on it",
                refusal.dropped
            );
            report.detail = Some(refusal.dependents.join("\n"));
            report.hint = Some(DROP_CASCADE_HINT.into());
        }
        if let LimboError::InvalidEnumLabel(invalid) = error {
            report.message = format!(
                "invalid input value for enum {}: \"{}\"",
                turso_pg_parser::quote_identifier(&invalid.type_name),
                invalid.label
            );
        }
        if let LimboError::PermissionDenied(denial) = error {
            report.message = permission_denied_message(denial);
            report.detail = permission_denied_detail(denial);
        }
        if let LimboError::Dialect(error) = error {
            report.detail.clone_from(&error.detail);
            report.hint.clone_from(&error.hint);
        }
        report
    }
}

fn constraint_name(violation: &ConstraintViolation, table: &str) -> Option<String> {
    if let Some(name) = &violation.constraint_name {
        return Some(name.clone());
    }
    match violation.kind {
        ConstraintKind::PrimaryKey => Some(format!("{table}_pkey")),
        ConstraintKind::Unique => {
            if let Some(index) = &violation.index_name {
                if !index.starts_with("sqlite_autoindex_") {
                    return Some(index.clone());
                }
            }
            Some(format!(
                "{}_{}_key",
                table,
                violation.column_names.join("_")
            ))
        }
        ConstraintKind::ForeignKey => {
            Some(default_fk_constraint_name(table, &violation.column_names))
        }
        ConstraintKind::Check => Some(format!("{table}_check")),
        ConstraintKind::NotNull
        | ConstraintKind::Trigger
        | ConstraintKind::Datatype
        | ConstraintKind::Other => None,
    }
}

/// The message of a constraint violation. A statement such as CREATE UNIQUE
/// INDEX or ALTER TABLE ADD CONSTRAINT can find a violation by a row that the
/// table already has. Such a violation gets the message that PostgreSQL gives
/// for it.
fn constraint_message(violation: &ConstraintViolation, report: &ErrorReport) -> String {
    let table = report.table_name.as_deref().unwrap();
    let constraint = report.constraint_name.as_deref().unwrap_or("");
    match violation.kind {
        ConstraintKind::PrimaryKey | ConstraintKind::Unique if violation.existing_row => {
            format!("could not create unique index \"{constraint}\"")
        }
        ConstraintKind::Check if violation.existing_row => {
            format!(
                "check constraint \"{constraint}\" of relation \"{table}\" is violated by some row"
            )
        }
        ConstraintKind::PrimaryKey | ConstraintKind::Unique => {
            format!("duplicate key value violates unique constraint \"{constraint}\"")
        }
        ConstraintKind::ForeignKey => format!(
            "insert or update on table \"{table}\" violates foreign key constraint \"{constraint}\""
        ),
        ConstraintKind::NotNull => {
            let column = report.column_name.as_deref().unwrap_or("");
            format!("null value in column \"{column}\" of relation \"{table}\" violates not-null constraint")
        }
        ConstraintKind::Check => {
            format!("new row for relation \"{table}\" violates check constraint \"{constraint}\"")
        }
        ConstraintKind::Trigger | ConstraintKind::Datatype | ConstraintKind::Other => {
            violation.message.clone()
        }
    }
}

fn constraint_detail(violation: &ConstraintViolation) -> Option<String> {
    // PostgreSQL does not show the row when a CHECK fails on a row that
    // the table already has.
    if violation.existing_row && violation.kind == ConstraintKind::Check {
        return None;
    }
    let values = format_values(&violation.values);
    if violation.row_values {
        Some(format!("Failing row contains ({values})."))
    } else if !violation.values.is_empty() {
        let columns = violation.column_names.join(", ");

        if let Some(ForeignKeyViolation::MissingParent { parent_table }) = &violation.foreign_key {
            Some(format!(
                "Key ({columns})=({values}) is not present in table \"{parent_table}\"."
            ))
        } else if violation.existing_row {
            Some(format!("Key ({columns})=({values}) is duplicated."))
        } else {
            Some(format!("Key ({columns})=({values}) already exists."))
        }
    } else {
        None
    }
}

impl ErrorReport {
    /// A DELETE or UPDATE of a row of `parent` removed a key that rows of
    /// `child_table` still reference. As in PostgreSQL 18, the error names
    /// the child table and its foreign key, and the DETAIL gives the removed
    /// key. A RESTRICT key has its own message.
    fn report_referenced_parent(
        &mut self,
        violation: &ConstraintViolation,
        parent: &str,
        child_table: &str,
        child_columns: &[String],
        restrict: bool,
    ) {
        let child = turso_core::namespace::demangle_name(true, child_table).1;
        let constraint = violation
            .constraint_name
            .clone()
            .unwrap_or_else(|| default_fk_constraint_name(child, child_columns));

        let (setting, referenced) = if restrict {
            ("RESTRICT setting of ", "referenced")
        } else {
            ("", "still referenced")
        };

        self.message = format!(
            "update or delete on table \"{parent}\" violates {setting}foreign key constraint \"{constraint}\" on table \"{child}\""
        );

        self.detail = Some(if violation.values.is_empty() {
            format!("Key is {referenced} from table \"{child}\".")
        } else {
            let columns = violation.column_names.join(", ");
            let values = format_values(&violation.values);
            format!("Key ({columns})=({values}) is {referenced} from table \"{child}\".")
        });

        self.table_name = Some(child.to_string());
        self.constraint_name = Some(constraint);
    }
}

pub(crate) fn default_fk_constraint_name(table: &str, columns: &[String]) -> String {
    format!("{table}_{}_fkey", columns.join("_"))
}

fn format_values(values: &[Value]) -> String {
    values
        .iter()
        .map(format_value)
        .collect::<Vec<_>>()
        .join(", ")
}

fn format_value(value: &Value) -> String {
    use turso_core::Numeric;
    match value {
        Value::Null => "null".to_string(),
        Value::Numeric(Numeric::Integer(i)) => i.to_string(),
        Value::Numeric(Numeric::Float(f)) => {
            let f = f64::from(*f);
            if f.fract() == 0.0 && f.abs() < 1e15 {
                format!("{}", f as i64)
            } else {
                format!("{f}")
            }
        }
        Value::Text(t) => t.as_str().to_string(),
        Value::Blob(b) => {
            let bytes: &[u8] = b.as_ref();
            format!(
                "\\x{}",
                bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            )
        }
    }
}

pub(crate) fn sqlstate(error: &LimboError) -> &'static str {
    match error {
        LimboError::ConstraintViolation(cv) => match cv.kind {
            ConstraintKind::PrimaryKey | ConstraintKind::Unique => ERRCODE_UNIQUE_VIOLATION,
            ConstraintKind::ForeignKey => match &cv.foreign_key {
                Some(ForeignKeyViolation::ReferencedParent { restrict: true, .. }) => {
                    ERRCODE_RESTRICT_VIOLATION
                }
                Some(
                    ForeignKeyViolation::MissingParent { .. }
                    | ForeignKeyViolation::ReferencedParent {
                        restrict: false, ..
                    },
                )
                | None => ERRCODE_FOREIGN_KEY_VIOLATION,
            },
            ConstraintKind::NotNull => ERRCODE_NOT_NULL_VIOLATION,
            ConstraintKind::Check => ERRCODE_CHECK_VIOLATION,
            ConstraintKind::Trigger | ConstraintKind::Datatype | ConstraintKind::Other => {
                ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION
            }
        },
        LimboError::ForeignKeyConstraint(_) => ERRCODE_FOREIGN_KEY_VIOLATION,
        LimboError::Constraint(msg) if msg.starts_with("invalid input for type boolean") => {
            ERRCODE_INVALID_TEXT_REPRESENTATION
        }
        LimboError::Constraint(_) => ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION,
        LimboError::LexerError(_) => ERRCODE_SYNTAX_ERROR,
        LimboError::ParseError(msg) => parse_error_sqlstate(msg),
        LimboError::UndefinedColumn(_) => ERRCODE_UNDEFINED_COLUMN,
        LimboError::SqlError(msg) => sql_error_sqlstate(msg),
        LimboError::PlanningError(_) => ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION,
        LimboError::DivisionByZero => ERRCODE_DIVISION_BY_ZERO,
        LimboError::InvalidTextRepresentation(_) | LimboError::InvalidEnumLabel(_) => {
            ERRCODE_INVALID_TEXT_REPRESENTATION
        }
        LimboError::IntegerOverflow | LimboError::NumberOutOfRange(_) => {
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
        }
        LimboError::TooBig => ERRCODE_STRING_DATA_RIGHT_TRUNCATION,
        LimboError::ArrayBoundTooLarge { .. }
        | LimboError::ArrayTooManyDimensions { .. }
        | LimboError::ArraySizeTooLarge => ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        LimboError::ArrayShape(_) => ERRCODE_ARRAY_SUBSCRIPT_ERROR,
        LimboError::ArrayOperand(_) => ERRCODE_DATA_EXCEPTION,
        LimboError::ArrayDimensionsUnsupported(_) => ERRCODE_FEATURE_NOT_SUPPORTED,
        LimboError::MalformedArrayLiteral(_) => ERRCODE_INVALID_TEXT_REPRESENTATION,
        LimboError::InvalidDate(_)
        | LimboError::InvalidTime(_)
        | LimboError::InvalidModifier(_) => ERRCODE_INVALID_DATETIME_FORMAT,
        LimboError::DatetimeFieldOverflow(_) => ERRCODE_DATETIME_FIELD_OVERFLOW,
        LimboError::InvalidArgument(msg) => invalid_argument_sqlstate(msg),
        LimboError::ConversionError(_) | LimboError::InvalidFormatter(_) => ERRCODE_DATA_EXCEPTION,
        LimboError::ParseIntError(_) | LimboError::ParseFloatError(_) => {
            ERRCODE_INVALID_TEXT_REPRESENTATION
        }
        LimboError::NullValue | LimboError::ArrayNullInput => ERRCODE_NULL_VALUE_NOT_ALLOWED,
        LimboError::InvalidColumnType
        | LimboError::InvalidBlobSize(_)
        | LimboError::DatatypeMismatch => ERRCODE_DATATYPE_MISMATCH,
        LimboError::SequenceExhausted(_) => ERRCODE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED,
        LimboError::TxError(msg) => tx_error_sqlstate(msg),
        LimboError::NoActiveTransaction { .. } => ERRCODE_NO_ACTIVE_SQL_TRANSACTION,
        LimboError::TransactionAlreadyActive => ERRCODE_ACTIVE_SQL_TRANSACTION,
        LimboError::ReadOnly => ERRCODE_READ_ONLY_SQL_TRANSACTION,
        LimboError::TxTerminated | LimboError::StatementsInProgress(_) => {
            ERRCODE_INVALID_TRANSACTION_STATE
        }
        LimboError::WriteWriteConflict
        | LimboError::BusySnapshot
        | LimboError::CommitDependencyAborted
        | LimboError::SchemaConflict
        | LimboError::SchemaUpdated
        | LimboError::Conflict(_) => ERRCODE_T_R_SERIALIZATION_FAILURE,
        LimboError::DatabaseFull => ERRCODE_DISK_FULL,
        LimboError::OutOfMemory => ERRCODE_OUT_OF_MEMORY,
        LimboError::TableLocked | LimboError::Busy => ERRCODE_LOCK_NOT_AVAILABLE,
        LimboError::Interrupt => ERRCODE_QUERY_CANCELED,
        LimboError::Raise(_, error) => raise_sqlstate(&error.to_string()),
        LimboError::RaiseIgnore => ERRCODE_ASSERT_FAILURE,
        LimboError::Corrupt(_) | LimboError::NotADB => ERRCODE_DATA_CORRUPTED,
        LimboError::Dialect(error) => error.code,
        LimboError::NotSupported(_) => ERRCODE_FEATURE_NOT_SUPPORTED,
        LimboError::PermissionDenied(_) => ERRCODE_INSUFFICIENT_PRIVILEGE,
        LimboError::DependentObjects(_) => ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
        LimboError::UndefinedObject { .. } => ERRCODE_UNDEFINED_OBJECT,
        LimboError::WrongObjectType(_) | LimboError::InvalidFunctionType { .. } => {
            ERRCODE_WRONG_OBJECT_TYPE
        }
        _ => ERRCODE_INTERNAL_ERROR,
    }
}

/// The SQLSTATE of a parse error that the engine raised. The rules that look
/// at the start of the message cannot match a name in the message, for
/// example a column named "no such object". The checks for dependent objects
/// come first, because their messages end with the error that the dependent
/// object gives, for example "no such column". A duplicate object is checked
/// before the "no such ..." rules, because its name sits inside the message, for
/// example a table named "no such table". A role is not a relation, so a
/// duplicate role has its own SQLSTATE.
fn parse_error_sqlstate(msg: &str) -> &'static str {
    if msg == turso_core::STACK_DEPTH_LIMIT_EXCEEDED {
        ERRCODE_STATEMENT_TOO_COMPLEX
    } else if msg.starts_with("enum label \"") && msg.ends_with("\" already exists") {
        ERRCODE_DUPLICATE_OBJECT
    } else if msg.starts_with('"') && msg.ends_with("\" is not an existing enum label") {
        ERRCODE_INVALID_PARAMETER_VALUE
    } else if msg.starts_with("type ") && msg.ends_with(" is not an enum") {
        ERRCODE_WRONG_OBJECT_TYPE
    } else if msg.starts_with("no such type: ") {
        ERRCODE_UNDEFINED_OBJECT
    } else if msg.starts_with("cannot rename value ")
        || msg.starts_with("cannot index an expression of enum type ")
        || msg.contains(" cannot be a key: the elements of an array of an enum type")
        || msg == turso_core::REPEATED_UNIQUE_COLUMNS_NOT_SUPPORTED
        || is_refused_trigger_assignment(msg)
    {
        ERRCODE_FEATURE_NOT_SUPPORTED
    } else if (msg.starts_with("cannot drop column") && msg.contains(": referenced in VIEW "))
        || msg.starts_with("cannot drop type")
        || msg.starts_with("cannot drop built-in type: ")
        || (msg.starts_with("cannot change column \"") && msg.contains("\" because policy \""))
        || (msg.starts_with("error in table ")
            && msg.contains(" after drop column: no such column"))
    {
        ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST
    } else if msg.starts_with("cannot INSERT into generated column ")
        || msg.starts_with("cannot UPDATE generated column ")
        || is_identity_write_error(msg)
    {
        ERRCODE_GENERATED_ALWAYS
    } else if is_invalid_sequence_parameter(msg) {
        ERRCODE_INVALID_PARAMETER_VALUE
    } else if msg.starts_with("type ") && msg.ends_with(" already exists") {
        ERRCODE_DUPLICATE_OBJECT
    } else if is_duplicate_object_error(msg) {
        ERRCODE_DUPLICATE_TABLE
    } else if msg.starts_with("role \"") && msg.ends_with("\" already exists") {
        ERRCODE_DUPLICATE_OBJECT
    } else if msg.contains("no such table")
        || msg.starts_with("no such view")
        || msg.contains("table not found")
        || msg.starts_with("no such object")
        || (msg.starts_with("table ") && msg.contains(" is not in FROM clause"))
    {
        ERRCODE_UNDEFINED_TABLE
    } else if msg.contains("no such column")
        || msg.contains("column not found")
        || msg.starts_with("cannot join using column ")
    {
        ERRCODE_UNDEFINED_COLUMN
    } else if msg.contains("no such function") || msg.contains("no such window") {
        ERRCODE_UNDEFINED_FUNCTION
    } else if msg.starts_with("cannot cast type ") {
        ERRCODE_CANNOT_COERCE
    } else if msg == turso_core::GENERATION_EXPRESSION_NOT_IMMUTABLE
        || msg == turso_core::INDEX_EXPRESSION_NOT_IMMUTABLE
        || msg == turso_core::INDEX_PREDICATE_NOT_IMMUTABLE
    {
        // FIXME(pg-catalog): HACK. Raised for a timestamp compared with a timestamptz in a
        // schema expression; delete together with timestamp_compared_with_timestamptz.
        ERRCODE_INVALID_OBJECT_DEFINITION
    } else if msg.starts_with("cannot compare type ") {
        // tursopg refuses comparisons that PostgreSQL may run, and it does not know
        // which ones. PostgreSQL itself reports 42883 for some of these, so this
        // code differs from 42883 only where PostgreSQL also refuses.
        ERRCODE_FEATURE_NOT_SUPPORTED
    } else if msg.contains("already exists") {
        ERRCODE_DUPLICATE_TABLE
    } else if msg.starts_with("ambiguous column name") || msg.ends_with("\" is ambiguous") {
        ERRCODE_AMBIGUOUS_COLUMN
    } else if msg.starts_with("misuse of aggregate")
        || msg.starts_with("aggregate functions are not allowed")
    {
        ERRCODE_GROUPING_ERROR
    } else if msg.starts_with("misuse of window function")
        || msg.starts_with("window functions are not allowed")
    {
        ERRCODE_WINDOWING_ERROR
    } else if msg.starts_with("invalid reference to FROM-clause entry")
        || msg == "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
        || msg == "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
        || msg.contains(" term out of range - should be between ")
    {
        ERRCODE_INVALID_COLUMN_REFERENCE
    } else if msg == "malformed JSON" {
        ERRCODE_INVALID_TEXT_REPRESENTATION
    } else if (msg.starts_with("sequence \"") || msg.starts_with("relation \""))
        && msg.ends_with("\" does not exist")
    {
        ERRCODE_UNDEFINED_TABLE
    } else if msg.starts_with('"')
        && (msg.contains("\" is not a") || msg.ends_with("\" is an index"))
    {
        ERRCODE_WRONG_OBJECT_TYPE
    } else if msg.starts_with("cannot change ownership of identity sequence") {
        ERRCODE_FEATURE_NOT_SUPPORTED
    } else if msg.starts_with("column \"") && msg.ends_with("\" does not exist") {
        ERRCODE_UNDEFINED_COLUMN
    } else if msg.starts_with("function ") && msg.ends_with(" does not exist") {
        ERRCODE_UNDEFINED_FUNCTION
    } else if msg.starts_with("there is no parameter $") {
        ERRCODE_UNDEFINED_PARAMETER
    } else if msg == "subqueries in policies are not supported"
        || (msg.contains("DISTINCT ON") && msg.ends_with(" is not supported"))
        || (msg.starts_with("the row of ") && msg.ends_with(" is not supported"))
    {
        ERRCODE_FEATURE_NOT_SUPPORTED
    } else if msg == "sequence must have same owner as table it is linked to" {
        ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE
    } else if msg == "no schema has been selected to create in" {
        ERRCODE_INVALID_SCHEMA_NAME
    } else if msg.contains("query_only mode") {
        ERRCODE_READ_ONLY_SQL_TRANSACTION
    } else {
        ERRCODE_SYNTAX_ERROR
    }
}

/// Whether a parse error refuses an assignment to NEW that PostgreSQL runs:
/// in a trigger that is not a BEFORE INSERT or UPDATE trigger, or to the
/// rowid or a generated column.
fn is_refused_trigger_assignment(msg: &str) -> bool {
    (msg.starts_with("only a BEFORE INSERT") && msg.contains(" trigger can set NEW."))
        || msg.starts_with("a trigger cannot set the ")
}

/// Whether a parse error reports that an object already exists, for example
/// `table t already exists`. The kind at the start and the suffix are checked,
/// so the name in between can contain the "no such ..." phrases. The message
/// for a missing INSERT column (`table t has no column named c`) has the same
/// start and can end with ` already exists` when the column name does, so it
/// is excluded.
fn is_duplicate_object_error(msg: &str) -> bool {
    const KINDS: [&str; 7] = [
        "table ",
        "view ",
        "View ",
        "index ",
        "trigger ",
        "schema ",
        "sequence ",
    ];
    msg.ends_with(" already exists")
        && KINDS.iter().any(|kind| msg.starts_with(kind))
        && !msg.contains(" has no column named ")
}

fn is_identity_write_error(msg: &str) -> bool {
    msg.starts_with("cannot insert a non-DEFAULT value into column \"")
        || (msg.starts_with("column \"") && msg.ends_with("\" can only be updated to DEFAULT"))
}

fn is_invalid_sequence_parameter(msg: &str) -> bool {
    msg == "INCREMENT must not be zero"
        || (msg.starts_with("MINVALUE (") && msg.contains(") must be less than MAXVALUE ("))
        || (msg.starts_with("START value (") && msg.contains(") cannot be "))
}

fn invalid_argument_sqlstate(msg: &str) -> &'static str {
    if msg.starts_with("no such database") {
        ERRCODE_INVALID_SCHEMA_NAME
    } else {
        ERRCODE_DATA_EXCEPTION
    }
}

/// The SQLSTATE of an error that a statement of the engine raised when it ran.
fn sql_error_sqlstate(msg: &str) -> &'static str {
    if msg.contains("ON CONFLICT DO UPDATE command cannot affect row a second time")
        || msg.contains("more than one row returned by a subquery used as an expression")
    {
        ERRCODE_CARDINALITY_VIOLATION
    } else if msg == "NOT NULL constraint failed" {
        ERRCODE_NOT_NULL_VIOLATION
    } else {
        ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION
    }
}

/// The SQLSTATE of a RAISE. The translator and the types of the engine check
/// values with RAISE, and PostgreSQL gives these checks their own SQLSTATE.
fn raise_sqlstate(msg: &str) -> &'static str {
    if msg.starts_with("cannot call ") || msg.ends_with(" must be an array of objects") {
        ERRCODE_INVALID_PARAMETER_VALUE
    } else {
        ERRCODE_RAISE_EXCEPTION
    }
}

fn tx_error_sqlstate(msg: &str) -> &'static str {
    if msg.contains("no such savepoint") {
        ERRCODE_S_E_INVALID_SPECIFICATION
    } else {
        ERRCODE_INVALID_TRANSACTION_STATE
    }
}

fn permission_denied_message(denial: &PermissionDenied) -> String {
    match (&denial.reason, &denial.object) {
        (Reason::Owner, object) => return format!("must be owner of {}", object_name(object)),
        (
            Reason::Policy {
                policy,
                using_condition,
            },
            Object::Table(name),
        ) => {
            let policy = policy
                .as_ref()
                .map_or(String::new(), |policy| format!(" \"{policy}\""));
            let condition = if *using_condition {
                " (USING expression)"
            } else {
                ""
            };
            return format!(
                "new row violates row-level security policy{policy}{condition} for table \"{name}\""
            );
        }
        _ => {}
    }
    match (denial.action, &denial.object) {
        (Action::CreateTemporary, _) => "permission denied to create temporary objects".into(),
        (Action::Create, Object::Role(_)) => "permission denied to create role".into(),
        (Action::Drop, Object::Role(_)) => "permission denied to drop role".into(),
        (Action::Write, Object::Setting(name)) => {
            format!("permission denied to set parameter \"{name}\"")
        }
        (Action::Read, Object::Setting(name)) => format!("permission denied to examine \"{name}\""),
        (Action::Analyze, _) => "permission denied to run ANALYZE".into(),
        (Action::Vacuum, _) => "permission denied to run VACUUM".into(),
        (Action::Reindex, _) => "permission denied to run REINDEX".into(),
        (Action::Optimize, _) => "permission denied to run OPTIMIZE".into(),
        (Action::Attach, _) => "permission denied to attach a database".into(),
        (Action::Detach, _) => "permission denied to detach a database".into(),
        (Action::SetRole, Object::Role(name)) => {
            format!("permission denied to set role \"{name}\"")
        }
        (_, Object::File(_)) => "permission denied to COPY from a file".into(),
        (_, object) => format!("permission denied for {}", object_name(object)),
    }
}

/// The DETAIL PostgreSQL gives with a denial, for the denials that have one.
fn permission_denied_detail(denial: &PermissionDenied) -> Option<String> {
    match (&denial.reason, denial.action, &denial.object) {
        (Reason::Privilege, Action::Create, Object::Role(_)) => {
            Some("Only roles with the CREATEROLE attribute may create roles.".to_string())
        }
        (Reason::Privilege, Action::Drop, Object::Role(_)) => Some(
            "Only roles with the CREATEROLE attribute and the ADMIN option on the target roles \
             may drop roles."
                .to_string(),
        ),
        _ => None,
    }
}

/// Names an object the way PostgreSQL does in its errors. Core's main
/// database is PostgreSQL's `public` schema.
fn object_name(object: &Object) -> String {
    match object {
        Object::Schema(name) if name == "main" => "schema public".to_string(),
        object => object.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_hint_reaches_the_error_report() {
        let error = sql_parse_error(turso_pg_parser::ParseError::Sqlstate {
            sqlstate: ERRCODE_FEATURE_NOT_SUPPORTED,
            message: "x is not supported".into(),
            hint: Some("Use y.".into()),
        });
        let report = ErrorReport::from(&error);
        assert_eq!(report.sqlstate, ERRCODE_FEATURE_NOT_SUPPORTED);
        assert_eq!(report.message, "x is not supported");
        assert_eq!(report.hint.as_deref(), Some("Use y."));
    }

    #[test]
    fn sqlstate_covers_errors_that_sql_alone_cannot_trigger() {
        for (e, code) in [
            (LimboError::Interrupt, ERRCODE_QUERY_CANCELED),
            (
                LimboError::WriteWriteConflict,
                ERRCODE_T_R_SERIALIZATION_FAILURE,
            ),
            (LimboError::BusySnapshot, ERRCODE_T_R_SERIALIZATION_FAILURE),
            (
                LimboError::CommitDependencyAborted,
                ERRCODE_T_R_SERIALIZATION_FAILURE,
            ),
            (
                LimboError::SchemaConflict,
                ERRCODE_T_R_SERIALIZATION_FAILURE,
            ),
            (LimboError::DatabaseFull, ERRCODE_DISK_FULL),
            (LimboError::OutOfMemory, ERRCODE_OUT_OF_MEMORY),
            (LimboError::Busy, ERRCODE_LOCK_NOT_AVAILABLE),
            (LimboError::ReadOnly, ERRCODE_READ_ONLY_SQL_TRANSACTION),
            (
                LimboError::NoActiveTransaction { op: "commit" },
                ERRCODE_NO_ACTIVE_SQL_TRANSACTION,
            ),
            (
                LimboError::TransactionAlreadyActive,
                ERRCODE_ACTIVE_SQL_TRANSACTION,
            ),
            (
                LimboError::Corrupt("page 3".to_string()),
                ERRCODE_DATA_CORRUPTED,
            ),
            (LimboError::NotADB, ERRCODE_DATA_CORRUPTED),
            (
                LimboError::InternalError("x".to_string()),
                ERRCODE_INTERNAL_ERROR,
            ),
            (LimboError::DivisionByZero, ERRCODE_DIVISION_BY_ZERO),
            (
                LimboError::IntegerOverflow,
                ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                LimboError::NumberOutOfRange("x".to_string()),
                ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                LimboError::UndefinedColumn("c".to_string()),
                ERRCODE_UNDEFINED_COLUMN,
            ),
            (
                LimboError::ForeignKeyConstraint("fk".to_string()),
                ERRCODE_FOREIGN_KEY_VIOLATION,
            ),
            (
                LimboError::Constraint("c".to_string()),
                ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION,
            ),
            (
                LimboError::ParseError(turso_core::STACK_DEPTH_LIMIT_EXCEEDED.to_string()),
                ERRCODE_STATEMENT_TOO_COMPLEX,
            ),
        ] {
            assert_eq!(
                ErrorReport::from(&e).sqlstate,
                code,
                "wrong SQLSTATE for {e:?}"
            );
        }
    }

    #[test]
    fn parse_errors_classify_by_message() {
        for (msg, code) in [
            ("no such table: t", ERRCODE_UNDEFINED_TABLE),
            ("no such view: v", ERRCODE_UNDEFINED_TABLE),
            (
                "table t is not in FROM clause — cross-database column references require the table to be explicitly joined",
                ERRCODE_UNDEFINED_TABLE,
            ),
            ("no such column: c", ERRCODE_UNDEFINED_COLUMN),
            (
                "cannot join using column c - column not present in both tables",
                ERRCODE_UNDEFINED_COLUMN,
            ),
            ("no such function: f", ERRCODE_UNDEFINED_FUNCTION),
            ("table t already exists", ERRCODE_DUPLICATE_TABLE),
            ("type t already exists", ERRCODE_DUPLICATE_OBJECT),
            ("relation \"t\" already exists", ERRCODE_DUPLICATE_TABLE),
            ("role \"r\" already exists", ERRCODE_DUPLICATE_OBJECT),
            (
                "role \"no such table\" already exists",
                ERRCODE_DUPLICATE_OBJECT,
            ),
            (
                "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
                ERRCODE_INVALID_COLUMN_REFERENCE,
            ),
            (
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                ERRCODE_INVALID_COLUMN_REFERENCE,
            ),
            (
                "1st DISTINCT ON term out of range - should be between 1 and 2",
                ERRCODE_INVALID_COLUMN_REFERENCE,
            ),
            (
                "1st ORDER BY term out of range - should be between 1 and 2",
                ERRCODE_INVALID_COLUMN_REFERENCE,
            ),
            ("ORDER BY \"a\" is ambiguous", ERRCODE_AMBIGUOUS_COLUMN),
            (
                "SELECT DISTINCT ON with a volatile function in the select list is not supported",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            (
                "an aggregate in a SELECT DISTINCT ON expression of a query with no other aggregate is not supported",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            (
                "a DISTINCT ON expression that is neither a GROUP BY expression nor an aggregate is not supported",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            (
                "a SELECT DISTINCT ON expression that computes on an aggregate in a query without GROUP BY is not supported",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            ("\"t\" is not a sequence", ERRCODE_WRONG_OBJECT_TYPE),
            ("\"t\" is not an index", ERRCODE_WRONG_OBJECT_TYPE),
            ("\"t_x\" is an index", ERRCODE_WRONG_OBJECT_TYPE),
            (
                "cannot change ownership of identity sequence",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            (
                "column \"c\" of relation \"t\" does not exist",
                ERRCODE_UNDEFINED_COLUMN,
            ),
            ("column \"c\" does not exist", ERRCODE_UNDEFINED_COLUMN),
            ("function f does not exist", ERRCODE_UNDEFINED_FUNCTION),
            ("there is no parameter $1", ERRCODE_UNDEFINED_PARAMETER),
            (
                "window functions are not allowed in policy expressions",
                ERRCODE_WINDOWING_ERROR,
            ),
            (
                "subqueries in policies are not supported",
                ERRCODE_FEATURE_NOT_SUPPORTED,
            ),
            (
                "cannot change column \"c\" of table \"t\" because policy \"p\" uses it",
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
            ),
            (
                "sequence must have same owner as table it is linked to",
                ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            ),
            (
                "table no such table already exists",
                ERRCODE_DUPLICATE_TABLE,
            ),
            (
                "table \"table not found\" already exists",
                ERRCODE_DUPLICATE_TABLE,
            ),
            (
                "index no such column already exists",
                ERRCODE_DUPLICATE_TABLE,
            ),
            (
                "view no such function already exists",
                ERRCODE_DUPLICATE_TABLE,
            ),
            ("no such table: already exists", ERRCODE_UNDEFINED_TABLE),
            (
                "table plain has no column named no such column already exists",
                ERRCODE_UNDEFINED_COLUMN,
            ),
            ("malformed JSON", ERRCODE_INVALID_TEXT_REPRESENTATION),
            (
                "error in table t after drop column: no such column: a",
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
            ),
            (
                "cannot INSERT into generated column \"b\"",
                ERRCODE_GENERATED_ALWAYS,
            ),
            (
                "cannot UPDATE generated column \"b\"",
                ERRCODE_GENERATED_ALWAYS,
            ),
            ("sequence \"s.q\" does not exist", ERRCODE_UNDEFINED_TABLE),
            (
                "no schema has been selected to create in",
                ERRCODE_INVALID_SCHEMA_NAME,
            ),
            (
                "Invalid statement: syntax error at or near \"'malformed JSON'\"",
                ERRCODE_SYNTAX_ERROR,
            ),
            ("unexpected token", ERRCODE_SYNTAX_ERROR),
            (
                "Cannot execute write statement in query_only mode",
                ERRCODE_READ_ONLY_SQL_TRANSACTION,
            ),
        ] {
            let e = LimboError::ParseError(msg.to_string());
            assert_eq!(
                ErrorReport::from(&e).sqlstate,
                code,
                "wrong SQLSTATE for parse error {msg:?}"
            );
        }
    }

    #[test]
    fn transaction_errors_classify_by_message() {
        for (msg, code) in [
            ("no such savepoint: sp", ERRCODE_S_E_INVALID_SPECIFICATION),
            ("transaction is busy", ERRCODE_INVALID_TRANSACTION_STATE),
        ] {
            let e = LimboError::TxError(msg.to_string());
            assert_eq!(
                ErrorReport::from(&e).sqlstate,
                code,
                "wrong SQLSTATE for tx error {msg:?}"
            );
        }
    }
}
