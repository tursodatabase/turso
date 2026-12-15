//! Runs cargo with the driver, and reads the facts of all crates.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::Value;

use crate::diff::git;
use crate::driver::ROOT_ENV;
use crate::facts::{Crate, Facts, Key};
use crate::names::add_names;

/// Runs `cargo check` with the driver, and returns the facts of all crates.
///
/// Cargo does not run the driver for a crate that did not change. Then the
/// facts from an earlier run are used. If they are missing, or if an older
/// version of the tool wrote them, this function deletes the `.rmeta` file of
/// the crate and runs cargo again, so that cargo compiles the crate again.
pub(crate) fn facts(root: &Path, cargo_args: &[String]) -> Result<Facts, String> {
    check_toolchain(root)?;
    let workspace = workspace(root)?;
    let (mut facts, stale) = check(root, cargo_args, &workspace.ids)?;
    if !stale.is_empty() {
        for artifact in &stale {
            std::fs::remove_file(artifact)
                .map_err(|error| format!("cannot remove {}: {error}", artifact.display()))?;
        }
        let (again, stale) = check(root, cargo_args, &workspace.ids)?;
        if let Some(artifact) = stale.first() {
            return Err(format!(
                "the driver wrote no facts for {}",
                artifact.display()
            ));
        }
        facts = again;
    }
    for (dir, deps) in &workspace.deps {
        let all = all_deps(deps, &workspace.deps);
        facts.packages.insert(dir.clone(), all);
    }
    add_unbuilt_files(root, &workspace.deps, &mut facts)?;
    Ok(facts)
}

/// The sysroot of the toolchain that built the tool. The driver links to the
/// compiler of this toolchain, so the other crates must use the same compiler.
const SYSROOT: &str = env!("TURSO_VISIBILITY_SYSROOT");

/// Fails if cargo does not use the toolchain that built the tool.
fn check_toolchain(root: &Path) -> Result<(), String> {
    let mut rustc = Command::new("rustc");
    rustc.current_dir(root).args(["--print", "sysroot"]);
    if let Some(name) = Path::new(SYSROOT).file_name() {
        rustc.env("RUSTUP_TOOLCHAIN", name);
    }
    let output = rustc
        .output()
        .map_err(|error| format!("cannot run rustc: {error}"))?;
    let sysroot = String::from_utf8_lossy(&output.stdout);
    if Path::new(sysroot.trim()) != Path::new(SYSROOT) {
        return Err(format!(
            "the tool needs the toolchain in {SYSROOT}, but cargo uses the toolchain in {}. \
             Build the tool again with the toolchain of the workspace",
            sysroot.trim()
        ));
    }
    Ok(())
}

/// The member packages of the workspace.
struct Workspace {
    /// The package IDs. Cargo runs the driver only for these packages.
    ids: BTreeSet<String>,
    /// The path dependencies of each package, by package directory.
    deps: BTreeMap<String, BTreeSet<String>>,
}

fn workspace(root: &Path) -> Result<Workspace, String> {
    let output = cargo(root)
        .args(["metadata", "--no-deps", "--format-version=1"])
        .stderr(Stdio::inherit())
        .output()
        .map_err(|error| format!("cannot run cargo: {error}"))?;
    if !output.status.success() {
        return Err("cargo metadata failed".to_string());
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("cargo metadata wrote bad JSON: {error}"))?;
    let ids: BTreeSet<String> = metadata
        .get("workspace_members")
        .and_then(Value::as_array)
        .ok_or("no workspace members")?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    let deps = path_deps(root, &metadata)
        .filter(|(id, ..)| ids.contains(*id))
        .map(|(_, dir, deps)| (dir, deps))
        .collect();
    Ok(Workspace { ids, deps })
}

/// Returns the facts, and the artifacts that have no current facts.
fn check(
    root: &Path,
    cargo_args: &[String],
    members: &BTreeSet<String>,
) -> Result<(Facts, Vec<PathBuf>), String> {
    let driver =
        std::env::current_exe().map_err(|error| format!("cannot find the driver: {error}"))?;
    let output = cargo(root)
        .arg("check")
        .args(cargo_args)
        .arg("--message-format=json-render-diagnostics")
        .env("RUSTC_WORKSPACE_WRAPPER", driver)
        .env(ROOT_ENV, root)
        // The driver makes separate artifacts for the workspace crates. The
        // incremental data of these artifacts needs gigabytes of disk.
        .env("CARGO_INCREMENTAL", "0")
        .stderr(Stdio::inherit())
        .output()
        .map_err(|error| format!("cannot run cargo: {error}"))?;
    if !output.status.success() {
        return Err("cargo check failed".to_string());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut facts = Facts::default();
    let mut stale = Vec::new();
    for line in stdout.lines() {
        let Some(artifact) = serde_json::from_str(line)
            .ok()
            .and_then(|message| compiled_artifact(&message, members))
        else {
            continue;
        };
        match Facts::read(&artifact.with_extension("facts")) {
            Some(crate_facts) => facts.merge(crate_facts),
            None => stale.push(artifact),
        }
    }
    Ok((facts, stale))
}

/// The output file of a crate that the driver compiles: the `.rmeta` file, or
/// the library of a proc-macro crate. `None` for other messages, for build
/// scripts, and for packages outside the workspace.
fn compiled_artifact(message: &Value, members: &BTreeSet<String>) -> Option<PathBuf> {
    if message.get("reason")?.as_str()? != "compiler-artifact" {
        return None;
    }
    if !members.contains(message.get("package_id")?.as_str()?) {
        return None;
    }
    let kinds = message.get("target")?.get("kind")?.as_array()?;
    if kinds
        .iter()
        .any(|kind| kind.as_str() == Some("custom-build"))
    {
        return None;
    }
    // Cargo writes the files of an example to `examples`, and of other crates
    // to `deps`.
    let files = message.get("filenames")?.as_array()?;
    files
        .iter()
        .filter_map(Value::as_str)
        .map(PathBuf::from)
        .find(|path| {
            path.parent()
                .is_some_and(|dir| dir.ends_with("deps") || dir.ends_with("examples"))
        })
}

/// Adds the names in the Rust files that no build compiled, for example a
/// module for another platform, or a package that the cargo arguments
/// exclude. The names in a file apply to the crates of its package. A package
/// without a build gets a crate with the key `<package directory>:package`.
///
/// A package outside the workspace counts only if it has a path dependency on
/// a workspace member. Other packages do not use the code of the workspace.
/// `deps` has the path dependencies of the workspace members.
fn add_unbuilt_files(
    root: &Path,
    deps: &BTreeMap<String, BTreeSet<String>>,
    facts: &mut Facts,
) -> Result<(), String> {
    let listed = git(
        root,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "*.rs",
        ],
    )?;
    let mut packages = BTreeMap::new();
    let mut ignored = BTreeSet::new();
    for file in listed.split('\0').filter(|file| !file.is_empty()) {
        if facts.files.contains(file) {
            continue;
        }
        let file = Path::new(file);
        let Some(package) = package_of(root, file, &mut packages) else {
            continue;
        };
        // Cargo compiles a build script, but the driver does not record it.
        if file == package.join("build.rs") {
            continue;
        }
        let Some(dir) = package.to_str().map(str::to_string) else {
            continue;
        };
        if ignored.contains(&dir) {
            continue;
        }
        if !facts.packages.contains_key(&dir) {
            // The manifest of the workspace root is virtual: it has no package.
            let outside = if dir.is_empty() {
                BTreeSet::new()
            } else {
                outside_deps(root, &package, deps)
            };
            if outside.is_empty() {
                ignored.insert(dir);
                continue;
            }
            facts.packages.insert(dir.clone(), all_deps(&outside, deps));
        }
        // A file that the working tree deleted is still in the index.
        let Ok(code) = std::fs::read_to_string(root.join(file)) else {
            continue;
        };
        let mut names = BTreeSet::new();
        add_names(&code, &mut names);
        let mut crates: Vec<Key> = facts
            .crates
            .iter()
            .filter(|(_, krate)| krate.dir == dir)
            .map(|(key, _)| key.clone())
            .collect();
        if crates.is_empty() {
            let key = format!("{dir}:package");
            let krate = Crate {
                dir,
                ..Crate::default()
            };
            facts.crates.insert(key.clone(), krate);
            crates.push(key);
        }
        for key in crates {
            let krate = facts.crates.get_mut(&key).expect("the crate exists");
            krate.unseen.extend(names.iter().cloned());
        }
    }
    Ok(())
}

/// The package of a file: the nearest directory above it with a
/// `Cargo.toml`, relative to the workspace root. `packages` keeps the answers
/// for directories.
fn package_of(
    root: &Path,
    file: &Path,
    packages: &mut BTreeMap<PathBuf, Option<PathBuf>>,
) -> Option<PathBuf> {
    let dir = file.parent()?;
    if let Some(package) = packages.get(dir) {
        return package.clone();
    }
    let package = if root.join(dir).join("Cargo.toml").is_file() {
        Some(dir.to_path_buf())
    } else {
        package_of(root, dir, packages)
    };
    packages.insert(dir.to_path_buf(), package.clone());
    package
}

/// The workspace members that a package outside the workspace has as path
/// dependencies. If cargo cannot read the manifest of the package, no build
/// of the package exists, and the set is empty. `deps` has the path
/// dependencies of the workspace members.
fn outside_deps(
    root: &Path,
    package: &Path,
    deps: &BTreeMap<String, BTreeSet<String>>,
) -> BTreeSet<String> {
    let output = cargo(root)
        .args([
            "metadata",
            "--no-deps",
            "--format-version=1",
            "--manifest-path",
        ])
        .arg(root.join(package).join("Cargo.toml"))
        .stderr(Stdio::null())
        .output();
    let Some(metadata) = output
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| serde_json::from_slice::<Value>(&output.stdout).ok())
    else {
        return BTreeSet::new();
    };
    let dir = package.to_str();
    path_deps(root, &metadata)
        .filter(|(_, package_dir, _)| Some(package_dir.as_str()) == dir)
        .flat_map(|(.., package_deps)| package_deps)
        .filter(|dep| deps.contains_key(dep))
        .collect()
}

/// The ID, the directory and the path dependencies of each package in the
/// output of `cargo metadata`: the dependencies of all kinds and for all
/// targets. A directory is relative to the workspace root.
fn path_deps<'a>(
    root: &'a Path,
    metadata: &'a Value,
) -> impl Iterator<Item = (&'a str, String, BTreeSet<String>)> + 'a {
    let relative = move |path: &Path| Some(path.strip_prefix(root).ok()?.to_str()?.to_string());
    let packages = metadata.get("packages").and_then(Value::as_array);
    packages.into_iter().flatten().filter_map(move |package| {
        let id = package.get("id")?.as_str()?;
        let manifest = Path::new(package.get("manifest_path")?.as_str()?);
        let dir = relative(manifest.parent()?)?;
        let dependencies = package.get("dependencies")?.as_array()?;
        let deps = dependencies
            .iter()
            .filter_map(|dependency| relative(Path::new(dependency.get("path")?.as_str()?)))
            .collect();
        Some((id, dir, deps))
    })
}

/// The packages that the code of a package can use: its path dependencies,
/// and their path dependencies. `deps` has the path dependencies of the
/// workspace members.
fn all_deps(
    direct: &BTreeSet<String>,
    deps: &BTreeMap<String, BTreeSet<String>>,
) -> BTreeSet<String> {
    let mut all = BTreeSet::new();
    let mut todo: Vec<&String> = direct.iter().collect();
    while let Some(dir) = todo.pop() {
        if all.insert(dir.clone()) {
            todo.extend(deps.get(dir).into_iter().flatten());
        }
    }
    all
}

/// A cargo command in `root` that uses the toolchain that built the tool.
/// In a normal build, rustup gives `RUSTUP_TOOLCHAIN` the same value. Thus the
/// build scripts see the same environment, and cargo does not run them again.
pub(crate) fn cargo(root: &Path) -> Command {
    let mut command = Command::new("cargo");
    command.current_dir(root);
    if let Some(name) = Path::new(SYSROOT).file_name() {
        command.env("RUSTUP_TOOLCHAIN", name);
    }
    command
}
