use std::fmt::{self, Display};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identifier(String);

impl Identifier {
    pub(super) fn new(name: impl Into<String>) -> Self {
        let name = name.into();
        assert!(
            !name.is_empty() && name.len() <= 63 && !name.contains('\0'),
            "SQL identifiers must contain 1..=63 UTF-8 bytes and no NUL"
        );
        Self(name)
    }

    pub(super) fn numbered(prefix: &str, index: usize) -> Self {
        Self::new(format!("{prefix} {index}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug)]
pub(super) struct Table {
    pub(super) name: Identifier,
    pub(super) index: usize,
    pub(super) columns: Vec<Column>,
}

#[derive(Clone, Debug)]
pub(super) struct Column {
    pub(super) name: Identifier,
    pub(super) data_type: DataType,
    pub(super) constraints: Vec<Constraint>,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum DataType {
    Integer,
    BigInt,
    Text,
    Boolean,
    SmallSerial,
    Serial,
    BigSerial,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Constraint {
    PrimaryKey,
    NotNull,
    Default(i32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Value {
    Null,
    Integer(i64),
    Text(String),
    Boolean(bool),
    Default,
}

#[derive(Clone, Debug)]
pub(super) struct SequenceOptions {
    pub(super) start: i64,
    pub(super) increment: i64,
    pub(super) min: i64,
    pub(super) max: i64,
    pub(super) cycle: bool,
}

#[derive(Clone, Debug)]
pub(super) struct Sequence {
    pub(super) name: Identifier,
    /// The type that `AS` names, or none for the default, bigint.
    pub(super) data_type: Option<SequenceType>,
    pub(super) options: Option<SequenceOptions>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SequenceType {
    SmallInt,
    Integer,
    BigInt,
}

#[derive(Clone, Debug)]
pub(super) struct Row(pub(super) Vec<Value>);

#[derive(Clone, Debug)]
pub(super) struct IndexKey {
    pub(super) column: Identifier,
    pub(super) direction: SortDirection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SortDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Debug)]
pub(super) enum Predicate {
    IsNull {
        column: Identifier,
        negated: bool,
    },
    Compare {
        column: Identifier,
        comparison: Comparison,
        value: i32,
    },
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Comparison {
    GreaterOrEqual,
    NotEqual,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Command {
    All,
    Select,
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum PolicyMode {
    Permissive,
    Restrictive,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum RlsAction {
    Enable,
    Force,
    Disable,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum PrivilegeAction {
    Grant,
    Revoke,
}

#[derive(Clone, Debug)]
pub(super) struct Policy {
    pub(super) name: Identifier,
    pub(super) table: Identifier,
    pub(super) mode: PolicyMode,
    pub(super) command: Command,
    pub(super) using: Option<Predicate>,
    pub(super) check: Option<Predicate>,
}

#[derive(Clone, Debug)]
pub(super) enum Statement {
    StandardConformingStrings,
    CreateTable(Table),
    CreateSequence(Sequence),
    SequenceNextval {
        name: Identifier,
    },
    SequenceSetval {
        name: Identifier,
        value: i64,
        is_called: bool,
    },
    Insert {
        table: Identifier,
        row: Row,
    },
    CreateIndex {
        name: Identifier,
        table: Identifier,
        keys: Vec<IndexKey>,
        unique: bool,
    },
    RowSecurity {
        table: Identifier,
        action: RlsAction,
    },
    CreatePolicy(Policy),
    AlterPolicy {
        name: Identifier,
        table: Identifier,
        using: Predicate,
    },
    DropPolicy {
        name: Identifier,
        table: Identifier,
    },
    Privilege {
        action: PrivilegeAction,
        command: Command,
        table: Identifier,
    },
    DefaultPrivilege {
        schema: Identifier,
        command: Command,
    },
}

#[derive(Clone, Debug)]
pub(super) struct Workload(pub(super) Vec<Statement>);

impl Table {
    pub(super) fn has_primary_key(&self) -> bool {
        self.columns.iter().any(Column::is_primary_key)
    }
}

impl Column {
    pub(super) fn is_primary_key(&self) -> bool {
        self.constraints
            .iter()
            .any(|c| matches!(c, Constraint::PrimaryKey))
    }

    pub(super) fn is_serial(&self) -> bool {
        matches!(
            self.data_type,
            DataType::SmallSerial | DataType::Serial | DataType::BigSerial
        )
    }

    pub(super) fn is_nullable(&self) -> bool {
        !self.is_serial()
            && !self
                .constraints
                .iter()
                .any(|c| matches!(c, Constraint::PrimaryKey | Constraint::NotNull))
    }
}

impl Display for Workload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for statement in &self.0 {
            writeln!(f, "{statement};")?;
        }
        Ok(())
    }
}

impl Display for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StandardConformingStrings => f.write_str("SET standard_conforming_strings = on"),
            Self::CreateTable(table) => {
                write!(f, "CREATE TABLE {} (", table.name)?;
                separated(f, &table.columns)?;
                f.write_str(")")
            }
            Self::CreateSequence(sequence) => {
                write!(f, "CREATE SEQUENCE {}", sequence.name)?;
                if let Some(data_type) = sequence.data_type {
                    write!(f, " AS {data_type}")?;
                }
                if let Some(options) = &sequence.options {
                    write!(
                        f,
                        " START {} INCREMENT {} MINVALUE {} MAXVALUE {} {}CYCLE",
                        options.start,
                        options.increment,
                        options.min,
                        options.max,
                        if options.cycle { "" } else { "NO " }
                    )?;
                }
                Ok(())
            }
            Self::SequenceNextval { name } => {
                write!(f, "SELECT nextval({})", regclass_literal(name))
            }
            Self::SequenceSetval {
                name,
                value,
                is_called,
            } => write!(
                f,
                "SELECT setval({}, {value}, {is_called})",
                regclass_literal(name)
            ),
            Self::Insert { table, row } => {
                write!(f, "INSERT INTO {table} VALUES (")?;
                separated(f, &row.0)?;
                f.write_str(")")
            }
            Self::CreateIndex {
                name,
                table,
                keys,
                unique,
            } => {
                f.write_str(if *unique {
                    "CREATE UNIQUE INDEX "
                } else {
                    "CREATE INDEX "
                })?;
                write!(f, "{name} ON {table} (")?;
                separated(f, keys)?;
                f.write_str(")")
            }
            Self::RowSecurity { table, action } => {
                let action = match action {
                    RlsAction::Enable => "ENABLE",
                    RlsAction::Force => "FORCE",
                    RlsAction::Disable => "DISABLE",
                };
                write!(f, "ALTER TABLE {table} {action} ROW LEVEL SECURITY")
            }
            Self::CreatePolicy(policy) => {
                let mode = match policy.mode {
                    PolicyMode::Permissive => "PERMISSIVE",
                    PolicyMode::Restrictive => "RESTRICTIVE",
                };
                write!(
                    f,
                    "CREATE POLICY {} ON {} AS {mode} FOR {} TO PUBLIC",
                    policy.name, policy.table, policy.command
                )?;
                if let Some(using) = &policy.using {
                    write!(f, " USING ({using})")?;
                }
                if let Some(check) = &policy.check {
                    write!(f, " WITH CHECK ({check})")?;
                }
                Ok(())
            }
            Self::AlterPolicy { name, table, using } => {
                write!(f, "ALTER POLICY {name} ON {table} USING ({using})")
            }
            Self::DropPolicy { name, table } => write!(f, "DROP POLICY {name} ON {table}"),
            Self::Privilege {
                action,
                command,
                table,
            } => match action {
                PrivilegeAction::Grant => write!(f, "GRANT {command} ON TABLE {table} TO PUBLIC"),
                PrivilegeAction::Revoke => {
                    write!(f, "REVOKE {command} ON TABLE {table} FROM PUBLIC")
                }
            },
            Self::DefaultPrivilege { schema, command } => write!(
                f,
                "ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT {command} ON TABLES TO PUBLIC"
            ),
        }
    }
}

impl Display for Column {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)?;
        for constraint in &self.constraints {
            write!(f, " {constraint}")?;
        }
        Ok(())
    }
}

impl Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
            Self::Text => "TEXT",
            Self::Boolean => "BOOLEAN",
            Self::SmallSerial => "SMALLSERIAL",
            Self::Serial => "SERIAL",
            Self::BigSerial => "BIGSERIAL",
        })
    }
}

impl Display for SequenceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SmallInt => "SMALLINT",
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
        })
    }
}

impl Display for Constraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PrimaryKey => f.write_str("PRIMARY KEY"),
            Self::NotNull => f.write_str("NOT NULL"),
            Self::Default(value) => write!(f, "DEFAULT {value}"),
        }
    }
}

impl Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0.replace('"', "\"\""))
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Integer(value) => write!(f, "{value}"),
            Self::Boolean(value) => write!(f, "{value}"),
            Self::Default => f.write_str("DEFAULT"),
            Self::Text(value) => {
                assert!(!value.contains('\0'), "PostgreSQL text cannot contain NUL");
                write!(f, "'{}'", value.replace('\'', "''"))
            }
        }
    }
}

impl Display for IndexKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}",
            self.column,
            match self.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            }
        )
    }
}

impl Display for Predicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IsNull { column, negated } => {
                write!(f, "{column} IS {}NULL", if *negated { "NOT " } else { "" })
            }
            Self::Compare {
                column,
                comparison,
                value,
            } => {
                let op = match comparison {
                    Comparison::GreaterOrEqual => ">=",
                    Comparison::NotEqual => "<>",
                };
                write!(f, "{column} {op} {value}")
            }
        }
    }
}

impl Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::All => "ALL",
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        })
    }
}

fn regclass_literal(name: &Identifier) -> String {
    format!("'{}'", name.to_string().replace('\'', "''"))
}

fn separated<T: Display>(f: &mut fmt::Formatter<'_>, items: &[T]) -> fmt::Result {
    for (index, item) in items.iter().enumerate() {
        if index != 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }
    Ok(())
}
