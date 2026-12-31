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
use crate::functions::{pgcrypto, ports, uuid_ossp, Extension, Port, Rows};

pub(crate) const EXTENSIONS: &[Extension] = &[
    pgcrypto::EXTENSION,
    Extension {
        name: "plpgsql",
        default_version: "1.0",
        other_versions: &[],
        comment: "PL/pgSQL procedural language",
        relocatable: false,
        members: &[],
    },
    uuid_ossp::EXTENSION,
];

// FIXME(pg-extension-members): a member with OUT parameters or defaults, such as pgcrypto's
// pgp_armor_headers, needs function_from_row to read proallargtypes, proargmodes and
// proargdefaults. Until a port of such a member is added, the build refuses it.
const _: () = {
    let mut extension = 0;
    while extension < EXTENSIONS.len() {
        let members = EXTENSIONS[extension].members;
        let mut member = 0;
        while member < members.len() {
            let row = &members[member];
            assert!(
                row.pronargdefaults == 0
                    && row.proallargtypes.is_none()
                    && row.proargmodes.is_none()
                    && row.proargdefaults.is_none(),
                "a member has OUT parameters or defaults"
            );
            member += 1;
        }
        extension += 1;
    }
};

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
