//! The command. See `USAGE`.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cargo::cargo;
use crate::check::{self, Finding, Usage};
use crate::diff::{git, Changed};
use crate::facts::Facts;
use crate::fix::{self, Edit};

const USAGE: &str = "\
Usage: turso-visibility [--fix] [--deny-struct-fields] [--base <commit>]
                        [-- <cargo arguments>]

Finds the items that the working tree adds or changes, compared with <commit>,
and that have more visibility than their uses need. The default <commit> is
the merge base of HEAD and origin/main. The command does not check a
generated file, which is a file whose first line starts with `// @generated`.

The fields of a struct follow the struct rule, and not their uses. The fields
of a struct that has methods are private. The fields of a struct that has no
methods have the visibility of the struct. A method is a function in an `impl`
block of the struct. A trait `impl` block that a derive wrote does not count.
A field with `keep_visibility` is the exception. A finding of the struct rule
is only a warning, unless the tool can make the field private.

  --fix   Change the visibility of these items. Then run `cargo fmt` and
          `cargo clippy -- --deny=warnings`. If clippy fails, put back the
          old text.

  --deny-struct-fields
          Fail for each finding of the struct rule.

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

/// Runs the command, and returns the exit code: 0 if no finding fails the
/// command, 1 if a finding does, and 2 for an error.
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
    /// A finding of the struct rule fails the command.
    deny_struct_fields: bool,
    base: Option<String>,
    cargo_args: Vec<String>,
}

impl Options {
    fn parse(args: &[String]) -> Result<Options, String> {
        let mut options = Options {
            help: false,
            fix: false,
            deny_struct_fields: false,
            base: None,
            cargo_args: Vec::new(),
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--fix" => options.fix = true,
                "--deny-struct-fields" => options.deny_struct_fields = true,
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
        println!("The changed items have the visibility that the rules give them.");
        return Ok(0);
    }
    let fails = |finding: &Finding| options.deny_struct_fields || !finding.is_struct_rule();
    for finding in &findings {
        println!("{}", message(&root, &facts, finding, !fails(finding)));
    }
    let edits: Vec<Edit> = findings
        .iter()
        .filter_map(|finding| edit(&facts, finding))
        .collect();
    if !options.fix {
        if !edits.is_empty() {
            println!("\nTo change the visibility of these items, run `{SCRIPT} --fix`.");
        }
        return Ok(findings.iter().any(fails).into());
    }
    if !edits.is_empty() {
        fix_and_verify(&root, &edits, &options.cargo_args)?;
    }
    // The findings that `--fix` does not fix.
    let mut others = findings
        .iter()
        .filter(|finding| edit(&facts, finding).is_none())
        .peekable();
    if others.peek().is_some() {
        println!("\n`--fix` only changes visibilities. Make the other changes by hand.");
    }
    Ok(others.any(fails).into())
}

/// The change that `--fix` makes for a finding.
fn edit(facts: &Facts, finding: &Finding) -> Option<Edit> {
    let (item, new) = match finding {
        Finding::Narrow { item, new }
        | Finding::LikeStruct {
            item,
            new,
            fixable: true,
        } => (item, new),
        Finding::Unused { .. }
        | Finding::UnusedMarker { .. }
        | Finding::Private { .. }
        | Finding::LikeStruct { fixable: false, .. } => return None,
    };
    let item = &facts.items[item];
    // A private field has no `pub...`, so the new visibility goes before the
    // field.
    let text = if item.vis_bytes.0 == item.vis_bytes.1 {
        format!("{new} ")
    } else {
        new.clone()
    };
    Some(Edit {
        file: item.file.clone(),
        bytes: item.vis_bytes,
        text,
    })
}

/// The line that the command prints for a finding. `warning` is true for a
/// finding that does not fail the command.
fn message(root: &Path, facts: &Facts, finding: &Finding, warning: bool) -> String {
    let item = &facts.items[finding.item()];
    // The source text of a visibility, for a message.
    let quote = |vis: &str| {
        if vis.is_empty() {
            "private".to_string()
        } else {
            format!("`{vis}`")
        }
    };
    let current = || {
        let text = std::fs::read_to_string(root.join(&item.file)).ok();
        let vis = text.and_then(|text| {
            text.get(item.vis_bytes.0..item.vis_bytes.1)
                .map(str::to_string)
        });
        quote(&vis.unwrap_or_else(|| "pub".to_string()))
    };
    let text = match finding {
        Finding::Narrow { new, .. } => {
            format!("{} can be {}, not {}", item.desc, quote(new), current())
        }
        Finding::Unused { usage, .. } => {
            let what = match usage {
                Usage::None => "is not used. Remove it, or",
                Usage::Written => "is never read. Remove it, or",
                Usage::Tests => "is used only in tests. Write `#[cfg(test)]` on it, or",
                Usage::Used => {
                    unreachable!("the tool lowers the visibility of an item that has a use")
                }
            };
            format!("{} {what} write `keep_visibility` on it.", item.desc)
        }
        Finding::UnusedMarker { needed, .. } => {
            let why = if needed.is_empty() {
                "it is private".to_string()
            } else {
                format!("it needs `{needed}`")
            };
            format!(
                "remove `keep_visibility` from {}: {why} also without it",
                item.desc
            )
        }
        Finding::Private { .. } => format!(
            "{} must be private, not {}, because its struct has methods. \
             Use a method in the code of other modules, or write `keep_visibility` on the field.",
            item.desc,
            current()
        ),
        Finding::LikeStruct { new, fixable, .. } => {
            let how = if *fixable {
                ""
            } else {
                ". A type of the field has less visibility than the struct. \
                 Give the type the visibility of the struct, or write `keep_visibility` on the field."
            };
            format!(
                "{} must be {}, not {}, because its struct has no methods{how}",
                item.desc,
                quote(new),
                current()
            )
        }
    };
    let line = match (finding, &item.marker) {
        (Finding::UnusedMarker { .. }, Some(marker)) => marker.lines.0,
        _ => item.head_lines.0,
    };
    let level = if warning { "warning: " } else { "" };
    format!("{}:{line}: {level}{text}", item.file)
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
