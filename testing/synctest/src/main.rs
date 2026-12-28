use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};
use synctest::driver::IoKind;
use synctest::parser::{self, Runner, TestFile, skip_reason};
use synctest::runner::{Outcome, RunOptions, run_test};

#[derive(Parser)]
#[command(about = "Runs .synctest files: sync scenarios with several clients and one sync server")]
struct Cli {
    #[command(subcommand)]
    command: CliCommand,
}

#[derive(Subcommand)]
enum CliCommand {
    /// Run the tests in the given files or directories.
    Run {
        paths: Vec<PathBuf>,
        /// The tursodb binary that serves as the sync server.
        #[arg(long, env = "TURSODB", default_value = default_tursodb())]
        tursodb: PathBuf,
        /// Run only the tests whose name contains this text.
        #[arg(long)]
        filter: Option<String>,
        /// Number of tests that run at the same time.
        #[arg(long, short = 'j')]
        jobs: Option<usize>,
        /// Longest time in seconds that one step can take.
        #[arg(long, default_value_t = 120)]
        step_timeout: u64,
        /// Keep the server log and the databases of failed tests.
        #[arg(long)]
        keep_failed: bool,
        /// Largest number of schedules to run for a test with an `interleave` block.
        #[arg(long, default_value_t = 200)]
        max_schedules: usize,
        /// Seed of the PCT scheduler that orders the tasks of an `interleave` block.
        #[arg(long, default_value_t = 0)]
        seed: u64,
        /// Depth of the PCT scheduler: a run switches tasks at most depth - 1 times at random
        /// points.
        #[arg(long, default_value_t = 3)]
        pct_depth: usize,
        /// Run only this schedule: the file (or the string) that a failed test printed.
        /// Use it with --filter to select the test.
        #[arg(long)]
        replay: Option<String>,
        /// Database IO of the clients: `yield` (in memory; every file operation yields) or
        /// `platform` (files on disk).
        #[arg(long, default_value = "yield", value_parser = parse_io)]
        io: IoKind,
        /// The program that runs the client steps: `rust` (sync/sdk-kit in process), `js` or
        /// `go` (a driver process for each client, see drivers/PROTOCOL.md).
        #[arg(long, default_value = "rust", value_parser = parse_runner)]
        runner: Runner,
        /// The command of the driver process (split at whitespace). Default: the driver of
        /// the runner in this repository.
        #[arg(long)]
        driver: Option<String>,
    },
    /// Parse the given files or directories and report syntax errors.
    Check {
        paths: Vec<PathBuf>,
        /// Print each place that has a runner tag, as `file:line: [runners] kind`.
        #[arg(long)]
        list_runner_tags: bool,
    },
}

fn parse_runner(value: &str) -> Result<Runner, String> {
    Runner::parse(value)
        .ok_or_else(|| format!("unknown runner `{value}`: expected `rust`, `js` or `go`"))
}

/// The driver command of a runner, in this repository.
fn default_driver(runner: Runner) -> Vec<String> {
    let repo = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    match runner {
        Runner::Rust => Vec::new(),
        Runner::Js => vec![
            "node".to_string(),
            format!("{repo}/testing/synctest/drivers/js/driver.mjs"),
        ],
        Runner::Go => vec![format!("{repo}/target/synctest-go-driver")],
    }
}

fn parse_io(value: &str) -> Result<IoKind, String> {
    match value {
        "yield" => Ok(IoKind::Yield),
        "platform" => Ok(IoKind::Platform),
        other => Err(format!(
            "unknown IO `{other}`: expected `yield` or `platform`"
        )),
    }
}

fn default_tursodb() -> &'static str {
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/debug/tursodb")
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }
    match cli.command {
        CliCommand::Check {
            paths,
            list_runner_tags,
        } => {
            let files = load_files(&paths)?;
            if list_runner_tags {
                for (path, file) in &files {
                    for tag in &file.runner_tags {
                        let runners: Vec<&str> = tag.runners.iter().map(|r| r.name()).collect();
                        println!(
                            "{}:{}: [{}] {}",
                            path.display(),
                            tag.line,
                            runners.join(","),
                            tag.kind
                        );
                    }
                }
            }
            let tests: usize = files.iter().map(|(_, file)| file.tests.len()).sum();
            println!("{} file(s), {tests} test(s): OK", files.len());
            Ok(())
        }
        CliCommand::Run {
            paths,
            tursodb,
            filter,
            jobs,
            step_timeout,
            keep_failed,
            max_schedules,
            seed,
            pct_depth,
            replay,
            io,
            runner,
            driver,
        } => {
            if !tursodb.exists() {
                bail!(
                    "{} does not exist: build it with `cargo build --bin tursodb` or pass --tursodb",
                    tursodb.display()
                );
            }
            let options = RunOptions {
                tursodb,
                step_timeout: Duration::from_secs(step_timeout),
                keep_failed,
                max_schedules,
                seed,
                pct_depth,
                replay,
                io,
                runner,
                driver: match driver {
                    Some(command) => command.split_whitespace().map(str::to_string).collect(),
                    None => default_driver(runner),
                },
            };
            let jobs =
                jobs.unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()));
            let files = load_files(&paths)?;
            let failed = run_all(files, filter, jobs, options);
            if failed > 0 {
                std::process::exit(1);
            }
            Ok(())
        }
    }
}

fn run_all(
    files: Vec<(PathBuf, TestFile)>,
    filter: Option<String>,
    jobs: usize,
    options: RunOptions,
) -> usize {
    let started = Instant::now();
    let mut queue = Vec::new();
    let mut skipped = 0;
    for (path, file) in files {
        for test in file.tests {
            if filter
                .as_ref()
                .is_some_and(|f| !test.name.contains(f.as_str()))
            {
                continue;
            }
            let label = format!("{}::{}", path.display(), test.name);
            if let Some(reason) = skip_reason(&file.skips, options.runner) {
                println!("SKIP {label}: {reason}");
                skipped += 1;
                continue;
            }
            queue.push((label, test));
        }
    }
    let queue = Arc::new(Mutex::new(queue.into_iter()));
    let options = Arc::new(options);
    let (sender, receiver) = mpsc::channel();
    for _ in 0..jobs.max(1) {
        let (queue, options, sender) = (queue.clone(), options.clone(), sender.clone());
        std::thread::spawn(move || {
            loop {
                let Some((label, test)) = queue.lock().unwrap().next() else {
                    break;
                };
                let started = Instant::now();
                let outcome = run_test(&test, &options);
                if sender.send((label, outcome, started.elapsed())).is_err() {
                    break;
                }
            }
        });
    }
    drop(sender);
    let (mut passed, mut known, mut failed) = (0, 0, 0);
    for (label, outcome, elapsed) in receiver {
        match outcome {
            Outcome::KnownIssue(note) => {
                passed += 1;
                known += 1;
                println!("ISSUE {label} ({elapsed:.1?}, {note})");
            }
            Outcome::Passed(note) => {
                passed += 1;
                match note {
                    Some(note) => println!("PASS {label} ({elapsed:.1?}, {note})"),
                    None => println!("PASS {label} ({elapsed:.1?})"),
                }
            }
            Outcome::Skipped(reason) => {
                skipped += 1;
                println!("SKIP {label}: {reason}");
            }
            Outcome::Failed(message) => {
                failed += 1;
                println!("FAIL {label} ({elapsed:.1?})\n{message}");
            }
        }
    }
    println!(
        "\n{passed} passed ({known} known issue), {failed} failed, {skipped} skipped in {:.1?}",
        started.elapsed()
    );
    failed
}

fn load_files(paths: &[PathBuf]) -> Result<Vec<(PathBuf, TestFile)>> {
    let mut found = Vec::new();
    for path in paths {
        collect(path, &mut found)?;
    }
    if found.is_empty() {
        bail!("no .synctest files found");
    }
    found.sort();
    found
        .into_iter()
        .map(|path| {
            let source = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read {}", path.display()))?;
            let mut file = parser::parse(&source).with_context(|| format!("{}", path.display()))?;
            let dir = path.parent().unwrap_or(Path::new(".")).to_path_buf();
            for test in &mut file.tests {
                test.dir = dir.clone();
            }
            Ok((path, file))
        })
        .collect()
}

fn collect(path: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    if path.is_dir() {
        for entry in std::fs::read_dir(path)? {
            collect(&entry?.path(), found)?;
        }
    } else if path.extension().is_some_and(|ext| ext == "synctest") {
        found.push(path.to_path_buf());
    } else if !path.exists() {
        bail!("{} does not exist", path.display());
    }
    Ok(())
}
