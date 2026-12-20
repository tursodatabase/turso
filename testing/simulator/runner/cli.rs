use clap::{
    Arg, Command, Error, Parser, ValueEnum,
    builder::{PossibleValue, TypedValueParser, ValueParserFactory},
    command,
    error::{ContextKind, ContextValue, ErrorKind},
};
use serde::{Deserialize, Serialize};
use turso_core::storage::sqlite3_ondisk::PageSize;

use crate::profiles::ProfileType;

/// IO backend selection for the simulator
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum IoBackend {
    /// Use the default platform IO (SimulatorIO wrapping PlatformIO)
    #[default]
    Default,
    /// Use in-memory IO backend
    Memory,
    /// Use io_uring backend (linux only)
    #[cfg(target_os = "linux")]
    IoUring,
    /// Use win_iocp backend (windows only)
    #[cfg(target_os = "windows")]
    #[value(name = "experimental_win_iocp")]
    WindowsIOCP,
}

#[derive(Parser, Debug, Clone, Serialize, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
#[command(name = "limbo-simulator")]
#[command(author, version, about, long_about = None)]
pub(crate) struct SimulatorCLI {
    #[clap(
        short,
        long,
        help = "set seed for reproducible runs",
        conflicts_with = "load"
    )]
    pub(crate) seed: Option<u64>,
    #[clap(
        short,
        long,
        help = "enable doublechecking, run the simulator with the plan twice and check output equality",
        conflicts_with = "differential"
    )]
    pub(crate) doublecheck: bool,
    #[clap(
        short = 'n',
        long,
        help = "change the maximum size of the randomly generated sequence of interactions",
        default_value_t = normal_or_miri(5000, 50),
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(super) maximum_tests: u32,
    #[clap(
        short = 'k',
        long,
        help = "change the minimum size of the randomly generated sequence of interactions",
        default_value_t = normal_or_miri(1000, 10),
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(super) minimum_tests: u32,
    #[clap(
        short = 't',
        long,
        help = "change the maximum time of the simulation(in seconds)",
        default_value_t = 60 * 60 // default to 1 hour
    )]
    pub(super) maximum_time: usize,
    #[clap(
        short = 'l',
        long,
        help = "load plan from the bug base",
        conflicts_with = "seed"
    )]
    pub(crate) load: Option<u64>,
    #[clap(
        short = 'w',
        long,
        help = "enable watch mode that reruns the simulation on file changes"
    )]
    pub(crate) watch: bool,
    #[clap(
        long,
        help = "run differential testing between sqlite and Limbo",
        conflicts_with = "doublecheck"
    )]
    pub(crate) differential: bool,
    #[clap(
        long,
        help = "enable brute force shrink (warning: it might take a long time)"
    )]
    pub(crate) enable_brute_force_shrinking: bool,
    #[clap(subcommand)]
    pub(crate) subcommand: Option<SimulatorCommand>,
    #[clap(long, help = "disable BugBase")]
    pub(crate) disable_bugbase: bool,
    #[clap(long, help = "disable heuristic shrinking")]
    pub(crate) disable_heuristic_shrinking: bool,
    #[clap(long, help = "disable UPDATE Statement")]
    disable_update: bool,
    #[clap(long, help = "disable DELETE Statement")]
    disable_delete: bool,
    #[clap(long, help = "disable CREATE Statement")]
    disable_create: bool,
    #[clap(long, help = "disable CREATE INDEX Statement")]
    disable_create_index: bool,
    #[clap(long, help = "disable DROP Statement")]
    disable_drop: bool,
    #[clap(
        long,
        help = "disable Insert-Values-Select Property",
        default_value_t = false
    )]
    pub(super) disable_insert_values_select: bool,
    #[clap(
        long,
        help = "disable Double-Create-Failure Property",
        default_value_t = false
    )]
    pub(super) disable_double_create_failure: bool,
    #[clap(long, help = "disable Select-Limit Property")]
    pub(super) disable_select_limit: bool,
    #[clap(long, help = "disable Delete-Select Property")]
    pub(super) disable_delete_select: bool,
    #[clap(long, help = "disable Drop-Select Property")]
    pub(super) disable_drop_select: bool,
    #[clap(
        long,
        help = "disable Select-Select-Optimizer Property",
        default_value_t = false
    )]
    pub(super) disable_select_optimizer: bool,
    #[clap(
        long,
        help = "disable Where-True-False-Null Property",
        default_value_t = false
    )]
    pub(super) disable_where_true_false_null: bool,
    #[clap(
        long,
        help = "disable UNION ALL preserves cardinality Property",
        default_value_t = false
    )]
    pub(super) disable_union_all_preserves_cardinality: bool,
    #[clap(
        long,
        help = "disable Lateral-Matches-Json-Each Property",
        default_value_t = false
    )]
    pub(super) disable_lateral_matches_json_each: bool,
    #[clap(
        long,
        help = "disable Savepoint-Rollback Property",
        default_value_t = false
    )]
    pub(super) disable_savepoint_rollback: bool,
    #[clap(long, help = "disable FsyncNoWait Property", default_value_t = false)]
    pub(super) disable_fsync_no_wait: bool,
    #[clap(long, help = "disable FaultyQuery Property")]
    pub(super) disable_faulty_query: bool,
    #[clap(long, help = "disable Reopen-Database fault")]
    pub(super) disable_reopen_database: bool,
    #[clap(long = "latency-prob", help = "added IO latency probability", value_parser = clap::value_parser!(u8).range(0..=100))]
    pub(super) latency_probability: Option<u8>,
    #[clap(long, help = "Minimum tick time in microseconds for simulated time")]
    pub(super) min_tick: Option<u64>,
    #[clap(long, help = "Maximum tick time in microseconds for simulated time")]
    pub(super) max_tick: Option<u64>,
    #[clap(long, help = "Enable MVCC feature")]
    pub(super) mvcc: Option<bool>,
    #[clap(
        long,
        help = "Page size in bytes, a power of two from 512 to 65536 [default: drawn from the seed]",
        value_parser = parse_page_size
    )]
    pub(super) page_size: Option<u32>,
    #[clap(
        long,
        help = "Keep all database and plan files",
        default_value_t = false
    )]
    pub(crate) keep_files: bool,
    #[clap(
        long,
        help = "Disable the SQLite integrity check at the end of a simulation",
        default_value_t = normal_or_miri(false, true)
    )]
    pub(super) disable_integrity_check: bool,
    #[clap(
        long = "io-backend",
        help = "Select the IO backend for the simulator [default: default, or picked by --swarm]",
        value_enum
    )]
    pub(super) io_backend: Option<IoBackend>,
    #[clap(long, default_value_t = ProfileType::Default)]
    /// Profile selector for Simulation run
    pub(crate) profile: ProfileType,
    /// Pick the statement mix, the properties, the faults, the connection count, the I/O
    /// backend and the clock ticks from the seed (swarm testing). The flags that you give
    /// keep their values.
    #[clap(long)]
    // A bug base entry from an older simulator has no `swarm` field.
    #[serde(default)]
    pub(crate) swarm: bool,
}

#[derive(Parser, Debug, Clone, Serialize, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
pub(crate) enum SimulatorCommand {
    #[clap(about = "run the simulator in a loop")]
    Loop {
        #[clap(
            short = 'n',
            long,
            help = "number of iterations to run the simulator",
            default_value_t = 5
        )]
        n: usize,
        #[clap(
            short = 's',
            long,
            help = "short circuit the simulator, stop on the first failure",
            default_value_t = false
        )]
        short_circuit: bool,
    },
    #[clap(about = "list all the bugs in the base")]
    List,
    #[clap(about = "run the simulator against a specific bug")]
    Test {
        #[clap(
            short = 'b',
            long,
            help = "run the simulator with previous buggy runs for the specific filter"
        )]
        filter: String,
    },
    /// Print profile Json Schema
    PrintSchema,
}

impl SimulatorCLI {
    pub(crate) fn validate(&mut self) -> anyhow::Result<()> {
        if self.watch {
            anyhow::bail!("watch mode is disabled for now");
        }
        if self.minimum_tests > self.maximum_tests {
            tracing::warn!(
                "minimum size '{}' is greater than '{}' maximum size, setting both to '{}'",
                self.minimum_tests,
                self.maximum_tests,
                self.maximum_tests
            );
            self.minimum_tests = self.maximum_tests;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct ProfileTypeParser;

impl TypedValueParser for ProfileTypeParser {
    type Value = ProfileType;

    fn parse_ref(
        &self,
        cmd: &Command,
        arg: Option<&Arg>,
        value: &std::ffi::OsStr,
    ) -> Result<Self::Value, Error> {
        let s = value
            .to_str()
            .ok_or_else(|| Error::new(ErrorKind::InvalidUtf8).with_cmd(cmd))?;

        ProfileType::parse(s).map_err(|_| {
            let mut err = Error::new(ErrorKind::InvalidValue).with_cmd(cmd);
            if let Some(arg) = arg {
                err.insert(
                    ContextKind::InvalidArg,
                    ContextValue::String(arg.to_string()),
                );
            }
            err.insert(
                ContextKind::InvalidValue,
                ContextValue::String(s.to_string()),
            );
            err.insert(
                ContextKind::ValidValue,
                ContextValue::Strings(
                    self.possible_values()
                        .unwrap()
                        .map(|s| s.get_name().to_string())
                        .collect(),
                ),
            );
            err
        })
    }

    fn possible_values(&self) -> Option<Box<dyn Iterator<Item = PossibleValue> + '_>> {
        use strum::VariantNames;
        Some(Box::new(
            Self::Value::VARIANTS
                .iter()
                .map(|variant| {
                    // Custom variant should be listed as a Custom path
                    if variant.eq_ignore_ascii_case("custom") {
                        "CUSTOM_PATH"
                    } else {
                        variant
                    }
                })
                .map(PossibleValue::new),
        ))
    }
}

impl ValueParserFactory for ProfileType {
    type Parser = ProfileTypeParser;

    fn value_parser() -> Self::Parser {
        ProfileTypeParser
    }
}

const fn normal_or_miri<T: Copy>(normal_val: T, miri_val: T) -> T {
    if cfg!(miri) { miri_val } else { normal_val }
}

fn parse_page_size(value: &str) -> Result<u32, String> {
    let size = value.parse::<u32>().map_err(|e| e.to_string())?;
    if PageSize::new(size).is_none() {
        return Err("must be a power of two from 512 to 65536".to_string());
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_size_flag_accepts_exactly_the_valid_sizes() {
        let valid = [
            "512", "1024", "2048", "4096", "8192", "16384", "32768", "65536",
        ];
        let invalid = ["0", "1", "256", "1000", "131072"];
        for (sizes, accepted) in [(&valid[..], true), (&invalid[..], false)] {
            for &size in sizes {
                let parsed = SimulatorCLI::try_parse_from(["limbo_sim", "--page-size", size]);
                assert_eq!(parsed.is_ok(), accepted, "--page-size {size}");
            }
        }
    }
}
