//! Builds `zones.bin` from the time zone data of a PostgreSQL release.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use clap::Parser;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Parser)]
struct Args {
    /// The directory with `tzdata.zi`.
    #[arg(long)]
    upstream: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value = "zic")]
    zic: PathBuf,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let tzdata_path = args.upstream.join("tzdata.zi");
    let tzdata = fs::read_to_string(&tzdata_path)?;
    let version = tzdata_version(&tzdata)?;
    let links = links_of(&tzdata)?;
    let zones = compile_zones(&args.zic, &tzdata_path, &links)?;

    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"TZDB");
    push_text(&mut bytes, &version)?;
    push_count(&mut bytes, zones.len())?;
    for (name, tzif) in &zones {
        push_text(&mut bytes, name)?;
        push_count(&mut bytes, tzif.len())?;
        bytes.extend_from_slice(tzif);
    }
    push_count(&mut bytes, links.len())?;
    for (name, target) in &links {
        push_text(&mut bytes, name)?;
        push_text(&mut bytes, target)?;
    }
    fs::write(&args.output, bytes)?;
    println!("{version}: {} zones, {} links", zones.len(), links.len());
    Ok(())
}

fn push_text(bytes: &mut Vec<u8>, text: &str) -> Result<()> {
    bytes.push(u8::try_from(text.len())?);
    bytes.extend_from_slice(text.as_bytes());
    Ok(())
}

fn push_count(bytes: &mut Vec<u8>, count: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(count)?.to_le_bytes());
    Ok(())
}

fn tzdata_version(tzdata: &str) -> Result<String> {
    tzdata
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("# version "))
        .map(str::to_owned)
        .ok_or_else(|| "tzdata.zi does not start with its version".into())
}

/// The `L target name` lines of tzdata.zi, by name.
fn links_of(tzdata: &str) -> Result<BTreeMap<String, String>> {
    let mut links = BTreeMap::new();
    for line in tzdata.lines().filter(|line| line.starts_with("L ")) {
        let fields: Vec<_> = line.split_whitespace().collect();
        let [_, target, name] = fields[..] else {
            return Err(format!("bad link line: {line}").into());
        };
        links.insert(name.to_owned(), target.to_owned());
    }
    Ok(links)
}

fn compile_zones(
    zic: &Path,
    tzdata: &Path,
    links: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let directory = tempfile::tempdir()?;
    let status = Command::new(zic)
        .args(["-b", "slim", "-d"])
        .arg(directory.path())
        .arg(tzdata)
        .status()?;
    if !status.success() {
        return Err(format!("zic failed: {status}").into());
    }
    let mut zones = BTreeMap::new();
    collect_files(directory.path(), directory.path(), &mut zones)?;
    zones.retain(|name, _| !links.contains_key(name));
    for target in links.values() {
        if !zones.contains_key(target) && !links.contains_key(target) {
            return Err(format!("the link target {target} is not a zone").into());
        }
    }
    Ok(zones)
}

fn collect_files(
    root: &Path,
    directory: &Path,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_files(root, &path, files)?;
        } else {
            let name = path
                .strip_prefix(root)?
                .components()
                .map(|part| part.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            files.insert(name, fs::read(&path)?);
        }
    }
    Ok(())
}
