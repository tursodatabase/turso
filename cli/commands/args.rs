use clap::{Args, ValueEnum};
use clap_complete::{ArgValueCompleter, CompletionCandidate, PathCompleter};

use crate::{input::OutputMode, opcodes_dictionary::OPCODE_DESCRIPTIONS};

#[derive(Debug, Clone, Args)]
pub(crate) struct IndexesArgs {
    /// LIKE pattern for the names of the tables
    pub(crate) tbl_name: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ExitArgs {
    /// Exit code
    #[arg(default_value_t = 0)]
    pub(crate) code: i32,
}

#[derive(Debug, Clone, Args)]
pub struct OpenArgs {
    /// Path or file: URI of the database to open
    #[arg(add = ArgValueCompleter::new(PathCompleter::file()))]
    pub path: String,
    // TODO see how to have this completed with the output of List Vfs function
    // Currently not possible to pass arbitrary
    /// Name of VFS
    pub(crate) vfs_name: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct SchemaArgs {
    // TODO depends on PRAGMA table_list for completions
    /// LIKE pattern, or GLOB pattern, for the names of the tables
    pub(crate) table_name: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub struct SetOutputArgs {
    /// File path to send output to
    #[arg(add = ArgValueCompleter::new(PathCompleter::file()))]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct OutputModeArgs {
    #[arg(value_enum)]
    pub(crate) mode: OutputMode,
}

fn opcodes_completer(current: &std::ffi::OsStr) -> Vec<CompletionCandidate> {
    let mut completions = vec![];

    let Some(current) = current.to_str() else {
        return completions;
    };

    let current = current.to_lowercase();

    let opcodes = &OPCODE_DESCRIPTIONS;

    for op in opcodes {
        // TODO if someone know how to do prefix_match with case insensitve in Rust
        // without converting the String to lowercase first, please fix this.
        let op_name = op.name.to_ascii_lowercase();
        if op_name.starts_with(&current) {
            completions.push(CompletionCandidate::new(op.name).help(Some(op.description.into())));
        }
    }

    completions
}

#[derive(Debug, Clone, Args)]
pub(crate) struct OpcodesArgs {
    /// Opcode to display description
    #[arg(add = ArgValueCompleter::new(opcodes_completer))]
    pub(crate) opcode: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct CwdArgs {
    /// Target directory
    #[arg(add = ArgValueCompleter::new(PathCompleter::dir()))]
    pub(crate) directory: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct NullValueArgs {
    pub(crate) value: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct StatsArgs {
    /// Toggle stats mode: on or off
    #[arg(value_enum)]
    pub(crate) toggle: Option<StatsToggle>,
    /// Reset stats after displaying
    #[arg(long, short, default_value_t = false)]
    pub(crate) reset: bool,
}

#[derive(Debug, ValueEnum, Clone)]
pub(crate) enum StatsToggle {
    /// Enable automatic stats display after each statement
    On,
    /// Disable automatic stats display
    Off,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct EchoArgs {
    #[arg(value_enum)]
    pub(crate) mode: EchoMode,
}

#[derive(Debug, ValueEnum, Clone)]
pub(crate) enum EchoMode {
    On,
    Off,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct TablesArgs {
    pub(crate) pattern: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub struct LoadExtensionArgs {
    /// Path to extension file
    #[arg(add = ArgValueCompleter::new(PathCompleter::file()))]
    pub path: String,
}

#[derive(Debug, ValueEnum, Clone)]
pub(crate) enum TimerMode {
    On,
    Off,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct TimerArgs {
    #[arg(value_enum)]
    pub(crate) mode: TimerMode,
}

#[derive(Debug, ValueEnum, Clone)]
pub(crate) enum DbConfigMode {
    On,
    Off,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct DbConfigArgs {
    pub(crate) config: Option<String>,
    #[arg(value_enum)]
    pub(crate) mode: Option<DbConfigMode>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct HeadersArgs {
    pub(crate) mode: HeadersMode,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct CloneArgs {
    /// Path or file: URI of the new database
    pub(crate) output_file: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ManualArgs {
    /// The manual page to display (e.g., "mcp")
    pub(crate) page: Option<String>,
}

#[derive(Debug, Clone, Args)]
pub struct ReadArgs {
    /// Path to the SQL file to execute
    #[arg(add = ArgValueCompleter::new(PathCompleter::file()))]
    pub path: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ParameterArgs {
    #[command(subcommand)]
    pub(crate) command: ParameterCommand,
}

#[derive(Debug, Clone, clap::Subcommand)]
pub(crate) enum ParameterCommand {
    /// Set a parameter value
    Set(ParameterSetArgs),
    /// List all stored parameters
    List,
    /// Clear one parameter or all parameters
    Clear(ParameterClearArgs),
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ParameterSetArgs {
    /// Parameter name like :name, @name, $name, ?1
    pub(crate) name: String,
    /// Parameter value
    pub(crate) value: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ParameterClearArgs {
    /// Parameter name to clear. If omitted, clears all.
    pub(crate) name: Option<String>,
}

#[derive(ValueEnum, Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum HeadersMode {
    On,
    Off,
}

#[derive(Debug, Clone, clap::Parser)]
pub(crate) struct DbtotxtArgs {
    #[clap(long = "page")]
    pub(crate) page_no: Option<i64>,
}
