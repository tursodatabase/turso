//! Writes `postgres/catalog/src/generated.rs` from the files of
//! `postgres/catalog/upstream`.
//!
//!     cargo run -p turso_pg_catalog_gen
//!
//! The paths can be given as arguments: `postgres.bki`, the output,
//! `system_functions.sql` and `initdb.bki`.

use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let catalog_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut args = std::env::args_os().skip(1);
    let input = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| catalog_dir.join("upstream/postgres.bki"));
    let output = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| catalog_dir.join("src/generated.rs"));

    let functions_input = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| catalog_dir.join("upstream/system_functions.sql"));

    let initdb_input = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| catalog_dir.join("upstream/initdb.bki"));

    let bki = match std::fs::read_to_string(&input) {
        Ok(bki) => bki,
        Err(error) => {
            eprintln!("error: cannot read {}: {error}", input.display());
            return ExitCode::FAILURE;
        }
    };
    let system_functions = match std::fs::read_to_string(&functions_input) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("error: cannot read {}: {error}", functions_input.display());
            return ExitCode::FAILURE;
        }
    };
    let initdb = match std::fs::read_to_string(&initdb_input) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("error: cannot read {}: {error}", initdb_input.display());
            return ExitCode::FAILURE;
        }
    };
    let code = match turso_pg_catalog_gen::generate(&bki, &system_functions, &initdb) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = std::fs::write(&output, code) {
        eprintln!("error: cannot write {}: {error}", output.display());
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
