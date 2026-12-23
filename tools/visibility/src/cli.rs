//! The command. See `USAGE`.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cargo::cargo;
use crate::check::{self, Finding, Usage};
use crate::diff::{git, Changed};
use crate::facts::Facts;
use crate::fix::{self, Edit};

const USAGE: &str = "\
Usage: turso-visibility [--fix] [--base <commit>] [-- <cargo arguments>]

Finds the items that the working tree adds or changes, compared with <commit>,
and that have more visibility than their uses need. The default <commit> is
the merge base of HEAD and origin/main. The command does not check a
generated file, which is a file whose first line starts with `// @generated`.

  --fix   Change the visibility of these items. Then run `cargo fmt` and
          `cargo clippy -- --deny=warnings`. If clippy fails, put back the
          old text.

The cargo arguments select the code to compile. The default is the code that
the CI clippy job compiles.

Code that the build does not compile can also use an item: doctests, exported
macros, code for other platforms or features, packages that the cargo
arguments exclude, and packages outside the workspace. The tool knows only the
names in this code. Thus it does not report an item that this code can use and
that has a name in this code.";

const DEFAULT_CARGO_ARGS: &[&str] = &[
    "--workspace",
    "--all-features",
    "--all-targets",
    "--locked",
    "--exclude",
    "memory-benchmark",
];

/// The script that builds and runs the tool. The messages tell the user to run it.
const SCRIPT: &str = "scripts/lint/visibility.sh";

/// Runs the command, and returns the exit code: 0 if the items have the
/// lowest visibility, 1 if they do not, and 2 for an error.
pub(crate) fn run(args: &[String]) -> i32 {
    match Options::parse(args).and_then(|options| execute(&options)) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            2
        }
    }
}

struct Options {
    help: bool,
    fix: bool,
    base: Option<String>,
    cargo_args: Vec<String>,
}

impl Options {
    fn parse(args: &[String]) -> Result<Options, String> {
        let mut options = Options {
            help: false,
            fix: false,
            base: None,
            cargo_args: Vec::new(),
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--fix" => options.fix = true,
                "--base" => {
                    options.base = Some(args.next().ok_or("write a commit after --base")?.clone())
                }
                "--" => options.cargo_args.extend(args.by_ref().cloned()),
                "-h" | "--help" => options.help = true,
                _ => return Err(format!("unknown argument `{arg}`\n\n{USAGE}")),
            }
        }
        if options.cargo_args.is_empty() {
            options.cargo_args = DEFAULT_CARGO_ARGS
                .iter()
                .map(|arg| arg.to_string())
                .collect();
        }
        Ok(options)
    }
}

fn execute(options: &Options) -> Result<i32, String> {
    if options.help {
        println!("{USAGE}");
        return Ok(0);
    }
    let root = PathBuf::from(git(Path::new("."), &["rev-parse", "--show-toplevel"])?.trim());
    let base = match &options.base {
        Some(base) => base.clone(),
        None => git(&root, &["merge-base", "HEAD", "origin/main"])?
            .trim()
            .to_string(),
    };
    let changed = Changed::from_git(&root, &base)?;
    if changed.is_empty() {
        println!("No Rust file changed since {base}.");
        return Ok(0);
    }
    let facts = crate::cargo::facts(&root, &options.cargo_args)?;
    let findings = check::find(&facts, &changed);
    if findings.is_empty() {
        println!("The changed items have the lowest visibility that their uses need.");
        return Ok(0);
    }
    for finding in &findings {
        println!("{}", message(&root, &facts, finding));
    }
    let edits: Vec<Edit> = findings
        .iter()
        .filter_map(|finding| match finding {
            Finding::Narrow { item, new } => {
                let item = &facts.items[item];
                Some(Edit {
                    file: item.file.clone(),
                    bytes: item.vis_bytes,
                    text: new.clone(),
                })
            }
            Finding::Unused { .. } | Finding::UnusedMarker { .. } => None,
        })
        .collect();
    // The findings that `--fix` does not fix.
    let others = findings.len() - edits.len();
    if !options.fix {
        if !edits.is_empty() {
            println!("\nTo change the visibility of these items, run `{SCRIPT} --fix`.");
        }
        return Ok(1);
    }
    if !edits.is_empty() {
        fix_and_verify(&root, &edits, &options.cargo_args)?;
    }
    if others > 0 {
        println!("\n`--fix` only changes visibilities. Make the other changes by hand.");
        return Ok(1);
    }
    Ok(0)
}

fn message(root: &Path, facts: &Facts, finding: &Finding) -> String {
    match finding {
        Finding::Narrow { item, new } => {
            let item = &facts.items[item];
            let current = std::fs::read_to_string(root.join(&item.file))
                .ok()
                .and_then(|text| {
                    text.get(item.vis_bytes.0..item.vis_bytes.1)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| "pub".to_string());
            let new = if new.is_empty() {
                "private".to_string()
            } else {
                format!("`{new}`")
            };
            format!(
                "{}:{}: {} can be {new}, not `{current}`",
                item.file, item.head_lines.0, item.desc
            )
        }
        Finding::Unused { item, usage } => {
            let item = &facts.items[item];
            let what = match usage {
                Usage::None => "is not used. Remove it, or",
                Usage::Written => "is never read. Remove it, or",
                Usage::Tests => "is used only in tests. Write `#[cfg(test)]` on it, or",
                Usage::Used => {
                    unreachable!("the tool lowers the visibility of an item that has a use")
                }
            };
            format!(
                "{}:{}: {} {what} write `keep_visibility` on it.",
                item.file, item.head_lines.0, item.desc
            )
        }
        Finding::UnusedMarker { item, needed } => {
            let item = &facts.items[item];
            let line = item
                .marker
                .as_ref()
                .map_or(item.head_lines.0, |marker| marker.lines.0);
            format!(
                "{}:{line}: remove `keep_visibility` from {}: it needs `{needed}` also without it",
                item.file, item.desc
            )
        }
    }
}

/// Applies the edits, formats the code and runs clippy. If a step fails, puts
/// back the old text of the files.
fn fix_and_verify(root: &Path, edits: &[Edit], cargo_args: &[String]) -> Result<(), String> {
    let originals = fix::apply(root, edits)?;
    let verified = run_command(cargo(root).args(["fmt", "--all"])).and_then(|()| {
        run_command(
            cargo(root)
                .arg("clippy")
                .args(cargo_args)
                .args(["--", "--deny=warnings"]),
        )
    });
    if let Err(error) = verified {
        let files: Vec<String> = originals
            .files()
            .map(|path| path.display().to_string())
            .collect();
        originals.restore().map_err(|restore| {
            format!("{error}. Then the old text of {files:?} could not be put back: {restore}")
        })?;
        return Err(format!(
            "{error} after the changes, so the tool put back the old text"
        ));
    }
    run_command(
        Command::new("git")
            .current_dir(root)
            .args(["--no-pager", "diff", "--"])
            .args(originals.files()),
    )?;
    println!("\nChanged the visibility of {} items.", edits.len());
    Ok(())
}

fn run_command(command: &mut Command) -> Result<(), String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let args: Vec<_> = command
        .get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    let status = command
        .status()
        .map_err(|error| format!("cannot run {program}: {error}"))?;
    if !status.success() {
        return Err(format!("`{program} {}` failed", args.join(" ")));
    }
    Ok(())
}
