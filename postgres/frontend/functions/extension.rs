//! Ports of `src/backend/commands/extension.c`.
//!
//! The extensions that a server can install are the ones of `EXTENSIONS`, where PostgreSQL reads
//! the control files of a directory.
//!
//! Not done: `pg_available_extension_versions`, `pg_extension_update_paths` and
//! `pg_extension_config_dump`.

use turso_core::Result;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, Extension, Port, Rows};

const EXTENSIONS: &[Extension] = &[Extension {
    name: "plpgsql",
    default_version: "1.0",
    comment: "PL/pgSQL procedural language",
}];

pub(super) const PORTS: &[Port] = ports![; set: pg_available_extensions];

/// `pg_available_extensions()`: the name, the default version and the comment of each
/// extension that can be installed.
fn pg_available_extensions(_call: &Call<'_>) -> Result<Rows> {
    let rows = EXTENSIONS.iter().map(|extension| {
        Ok(vec![
            datum::text(extension.name),
            datum::text(extension.default_version),
            datum::text(extension.comment),
        ])
    });
    Ok(Box::new(rows))
}
