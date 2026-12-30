//! Writes `postgres/catalog/src/generated.rs` and
//! `postgres/parser/errcodes.rs` from the files of
//! `postgres/catalog/upstream` and from `postgres/catalog/raised-errcodes.txt`.
//!
//!     cargo run -p turso_pg_catalog_gen
//!
//! The paths can be given as arguments: `postgres.bki`, the output,
//! `system_functions.sql`, `initdb.bki`, `pin_oids.h`, `errcodes.txt`,
//! `raised-errcodes.txt` and the output for the error codes.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use turso_pg_catalog_gen::Upstream;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let catalog_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut args = std::env::args_os().skip(1);
    // The next argument, or the file `default` of the catalog directory.
    let mut path = |default: &str| {
        args.next()
            .map(PathBuf::from)
            .unwrap_or_else(|| catalog_dir.join(default))
    };
    let bki = read(&path("upstream/postgres.bki"))?;
    let output = path("src/generated.rs");
    let system_functions = read(&path("upstream/system_functions.sql"))?;
    let initdb = read(&path("upstream/initdb.bki"))?;
    let pin_oids = read(&path("upstream/pin_oids.h"))?;
    let errcodes = read(&path("upstream/errcodes.txt"))?;
    let raised_errcodes = read(&path("raised-errcodes.txt"))?;
    let errcodes_output = path("../parser/errcodes.rs");

    let code = turso_pg_catalog_gen::generate(&Upstream {
        bki: &bki,
        system_functions: &system_functions,
        initdb: &initdb,
        pin_oids: &pin_oids,
    })?;
    let errcodes = turso_pg_catalog_gen::errcodes::generate(&errcodes, &raised_errcodes)?;
    write(&output, &code)?;
    write(&errcodes_output, &errcodes)
}

fn write(path: &Path, code: &str) -> Result<(), String> {
    std::fs::write(path, code).map_err(|error| format!("cannot write {}: {error}", path.display()))
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))
}
